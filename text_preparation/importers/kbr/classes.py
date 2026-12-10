"""This module contains the definition of KBR importer classes.

The classes define newspaper Issues and Pages objects which convert OCR data in
the KBR ALTO format to a unified canonical format.
KBR data does not have METS files, only ALTO XML files, in two layouts:

- ``16TB_disk``: one directory per issue with ALTO XML and JPEG files, paired by page number;
- ``BelgicaPress`` (BP): flat year directories (XML in one tree, PDF images in another),
  paired by file stem.

Image sizes (``fw``/``fh``) are taken from the NAS ``renaming_info.json`` if present,
otherwise from the source image headers (without decoding). ALTO coordinates are
rescaled to the image space when the ALTO page size differs (ratio per page).
These classes are subclasses of generic Mets/Alto importer classes.
"""

import json
import logging
import os
from collections import Counter
from glob import glob
from typing import Any

from bs4 import BeautifulSoup

from impresso_essentials.utils import SourceType, SourceMedium, timestamp
from text_preparation.importers.mets_alto import (
    MetsAltoCanonicalIssue,
    MetsAltoCanonicalPage,
)
from text_preparation.importers.mets_alto import alto
from text_preparation.importers.kbr.detect import KbrIssueDir
from text_preparation.importers.kbr.helpers import (
    scale_coordinates,
    glob_escape,
    get_image_size,
    get_alto_page_size,
)

from text_preparation.utils import get_reading_order

logger = logging.getLogger(__name__)

IIIF_ENDPOINT_URI = "https://impresso-project.ch/api/proxy/iiif/"
IIIF_SUFFIX = "info.json"

# below this deviation, the image/ALTO ratio is considered to be 1
RATIO_TOLERANCE = 0.005


class KbrNewspaperPage(MetsAltoCanonicalPage):
    """Newspaper page in KBR (ALTO) format.

    Args:
        _id (str): Canonical page ID.
        number (int): Page number.
        filename (str): Name of the Alto XML page file.
        basedir (str): Directory where the Alto file is located.
        page_size (tuple[int, int] | None): Width and height of the page image.
        ratio (tuple[float, float]): Image/ALTO size ratio (x, y).
        image_filename (str | None): Name of the source image (jpeg or pdf).
        encoding (str, optional): Encoding of XML file. Defaults to 'utf-8'.

    Attributes:
        id (str): Canonical Page ID (e.g. ``bruxellois-1917-08-08-a-p0001``).
        number (int): Page number.
        page_data (dict[str, Any]): Page data according to canonical format.
        issue (KbrNewspaperIssue): Issue this page is from.
        filename (str): Name of the Alto XML page file.
        basedir (str): Directory where the Alto file is located.
        ratio (tuple[float, float]): Image/ALTO size ratio (x, y).
    """

    def __init__(
        self,
        _id: str,
        number: int,
        filename: str,
        basedir: str,
        page_size: tuple[int, int] | None = None,
        ratio: tuple[float, float] = (1.0, 1.0),
        image_filename: str | None = None,
        encoding: str = "utf-8",
    ) -> None:
        super().__init__(_id, number, filename, basedir, encoding)

        self.ratio = ratio
        self.image_filename = image_filename
        # notes about this page (e.g. missing image), added to the page's "n" when parsing
        self.notes: list[str] = []

        self.iiif_img_base_uri = os.path.join(IIIF_ENDPOINT_URI, self.id)
        self.page_data["iiif_img_base_uri"] = self.iiif_img_base_uri

        # Add the facsimile height and width to the page data if provided
        if page_size:
            self.page_data["fw"] = page_size[0]
            self.page_data["fh"] = page_size[1]

    def add_issue(self, issue: "KbrNewspaperIssue") -> None:
        """Add the given `KbrNewspaperIssue` as an attribute for this class.

        Args:
            issue (KbrNewspaperIssue): Issue this page is from
        """
        self.issue = issue

    def parse(self) -> None:
        """Parse the page and add the notes about its source files to the page notes."""
        super().parse()
        if self.notes:
            self.page_data["n"] = self.notes + self.page_data.get("n", [])

    def _convert_coordinates(
        self, page_regions: list[dict[str, Any]]
    ) -> tuple[bool, list[dict[str, Any]]]:
        """Rescale all ALTO coordinates to the image space using the page ratio.

        Returns:
            tuple[bool, list[dict[str, Any]]]: whether the coordinates are in image space
                (always True), and the (rescaled) regions.
        """
        if self.ratio == (1.0, 1.0):
            return True, page_regions
        for region in page_regions:
            region["c"] = scale_coordinates(region["c"], self.ratio)
            for paragraph in region["p"]:
                paragraph["c"] = scale_coordinates(paragraph["c"], self.ratio)
                for line in paragraph["l"]:
                    line["c"] = scale_coordinates(line["c"], self.ratio)
                    for token in line["t"]:
                        token["c"] = scale_coordinates(token["c"], self.ratio)
        return True, page_regions


class KbrNewspaperIssue(MetsAltoCanonicalIssue):
    """Newspaper Issue in KBR (ALTO) format.

    KBR data does not have METS files - only ALTO XML files, either organized in
    issue directories (16TB_disk) or in flat year directories (BelgicaPress).
    All functions defined in this child class are specific to parsing KBR ALTO format.

    Args:
        issue_dir (KbrIssueDir): Identifying information about the issue.

    Attributes:
        id (str): Canonical Issue ID (e.g. ``bruxellois-1917-08-08-a``).
        edition (str): Lower case letter ordering issues of the same day.
        alias (str): Newspaper unique alias (identifier or name).
        path (str): Directory containing the issue's ALTO files.
        date (datetime.date): Publication date of issue.
        issue_data (dict[str, Any]): Issue data according to canonical format.
        pages (list): list of :obj:`KbrNewspaperPage` instances from this issue.
        page_sizes (dict): Page number -> (width, height) of the page image.
        page_ratios (dict): Page number -> (x, y) ratio image size / ALTO size.
        bp_source_dir (bool): Whether the issue is from the BelgicaPress layout.
    """

    def __init__(self, issue_dir: KbrIssueDir) -> None:
        # Initialize attributes to prevent errors before calling super().__init__
        self.page_sizes = {}
        self.page_ratios = {}
        self._notes = []

        self.issue_metadata = issue_dir.metadata_entry
        self.file_prefix = issue_dir.file_prefix
        # BelgicaPress issues are the ones selected by a file prefix in a year directory
        self.bp_source_dir = bool(issue_dir.file_prefix)
        self.media_title_variant = self.issue_metadata.get("title")

        # directory with the source images: the issue dir (disk), or the PDF year dir (BP)
        self.src_img_dir = issue_dir.path
        if self.bp_source_dir:
            self.src_img_dir = issue_dir.path.replace("BelgicaPress XML", "BelgicaPress PDF")
        # path of the source files relative to the base dir (starting at "KBR/")
        self.kbr_path = "KBR/" + issue_dir.path.split("KBR/", 1)[-1]
        if self.bp_source_dir:
            self.kbr_path = os.path.join(self.kbr_path, issue_dir.file_prefix + "*.xml")

        super().__init__(issue_dir)

    def _load_renaming_info(self) -> dict[str, Any]:
        """Load the NAS renaming_info.json of this issue if the images directory exists."""
        images_basedir = self.path.split("KBR")[0].replace("original", "images")
        img_path = os.path.join(
            images_basedir,
            self.alias,
            f"{self.date.year:04d}",
            f"{self.date.month:02d}",
            f"{self.date.day:02d}",
            self.edition,
        )
        info_file = os.path.join(img_path, "renaming_info.json")
        if os.path.isdir(img_path) and not os.path.isfile(info_file):
            logger.info(
                "%s - images dir exists but no renaming_info.json, using source files", self.id
            )
        if os.path.isdir(img_path) and os.path.isfile(info_file):
            try:
                with open(info_file, "r", encoding="utf-8") as f:
                    return json.load(f)
            except (OSError, ValueError) as e:
                self._notes.append(f"Could not read {info_file}: {e}")
        return {}

    def _discover_files(self) -> dict[int, dict[str, str | None]]:
        """Map each page number to its ALTO file, image file and ids, for both layouts."""
        found = {}
        imgs_found = {}
        if self.bp_source_dir:
            pattern = os.path.join(glob_escape(self.path), glob_escape(self.file_prefix) + "*.xml")
            for xml_path in glob(pattern):
                stem = os.path.basename(xml_path)[:-4]
                try:
                    page_no = int(stem.rsplit("-", 1)[1])
                except (IndexError, ValueError):
                    logger.warning("Could not extract page number from %s", xml_path)
                    continue
                found[page_no] = {
                    "xml": os.path.basename(xml_path),
                    "img": stem + ".pdf",
                }
            img_pattern = os.path.join(
                glob_escape(self.src_img_dir), glob_escape(self.file_prefix) + "*.pdf"
            )
            for img_path in glob(img_pattern):
                try:
                    imgs_found[int(os.path.basename(img_path)[:-4].rsplit("-", 1)[1])] = (
                        os.path.basename(img_path)
                    )
                except (IndexError, ValueError):
                    continue
        else:
            xmls, imgs = {}, {}
            for filename in os.listdir(self.path):
                stem, ext = os.path.splitext(filename)
                if ext.lower() not in (".xml", ".jpeg", ".jpg"):
                    continue
                try:
                    # BE-KBR00_{idn}_{date}_{..}_{page4}_{unique_id}
                    page_no = int(stem.split("_")[-2])
                except (IndexError, ValueError):
                    logger.warning("Could not extract page number from %s", filename)
                    continue
                (xmls if ext.lower() == ".xml" else imgs)[page_no] = filename
            for page_no, xml in xmls.items():
                found[page_no] = {
                    "xml": xml,
                    "img": imgs.get(page_no),
                }
            imgs_found = imgs

        # source images without an ALTO file cannot become pages: note them at issue level
        for page_no in sorted(set(imgs_found) - set(found)):
            msg = (
                f"{self.id} - page {page_no}: source image {imgs_found[page_no]} found "
                "but there is no ALTO XML file for it, so no page was created."
            )
            self._notes.append(msg)
            logger.warning(msg)
        return found

    def _find_pages(self) -> None:
        """Detect and create the issue pages using the ALTO XML files.

        Pages are paired with their image by page number (disk) or file stem (BP).
        The image size is taken from ``renaming_info.json`` if available, otherwise from
        the image header, otherwise from the ALTO (with a note). The ratio image/ALTO is
        stored per page, and in `page_ratios`.

        Created `KbrNewspaperPage` instances are added to the `pages` attribute.
        """
        found = self._discover_files()
        if not found:
            logger.warning("No ALTO XML files found in %s", self.path)
            return

        renaming_info = self._load_renaming_info()
        self.pages = []
        for page_num in sorted(found):
            info = found[page_num]
            filename = info["xml"]
            page_id = f"{self.id}-p{str(page_num).zfill(4)}"
            try:
                alto_size = get_alto_page_size(os.path.join(self.path, filename))
                ren = renaming_info.get(str(page_num), {})
                img_name = ren.get("original_filename") or info["img"]

                img_size = None
                if ren.get("width") and ren.get("height"):
                    img_size = (int(ren["width"]), int(ren["height"]))
                elif info["img"]:
                    img_size = get_image_size(os.path.join(self.src_img_dir, info["img"]))

                page_notes = []
                if img_size is None:
                    expected = info["img"]
                    if expected and not os.path.isfile(os.path.join(self.src_img_dir, expected)):
                        what = f"the source image {expected} is missing"
                        img_name = None
                    else:
                        what = f"the size of the source image {expected} could not be read"
                    msg = (
                        f"{page_id} - {what}: the ALTO page size {alto_size} is used "
                        "for the facsimile size (ratio 1)."
                    )
                    page_notes.append(msg)
                    self._notes.append(msg)
                    logger.warning(msg)
                    img_size = alto_size

                ratio = (1.0, 1.0)
                if img_size and alto_size:
                    ratio = (img_size[0] / alto_size[0], img_size[1] / alto_size[1])
                    if max(abs(ratio[0] - 1), abs(ratio[1] - 1)) < RATIO_TOLERANCE:
                        ratio = (1.0, 1.0)

                self.page_sizes[page_num] = img_size
                self.page_ratios[page_num] = ratio
                page = KbrNewspaperPage(
                    page_id,
                    page_num,
                    filename,
                    self.path,
                    page_size=img_size,
                    ratio=ratio,
                    image_filename=img_name,
                )
                page.notes = page_notes
                self.pages.append(page)
            except Exception as e:
                logger.error(
                    "Adding page %s %s %s raised exception: %s", page_num, page_id, filename, e
                )
                raise e

    def _legacy_common(self, page: KbrNewspaperPage) -> dict[str, Any]:
        """Legacy fields shared by all content items of a page."""
        legacy = {
            "src_files": {"alto_xml": page.filename},
            "kbr_path": self.kbr_path,
        }
        if page.image_filename:
            legacy["src_files"]["image"] = page.image_filename
        # provider ids, only when present in the metadata
        for key in ["title_kbr_id", "title_idn", "issue_kbr_id"]:
            if self.issue_metadata.get(key):
                legacy[key] = self.issue_metadata[key]
        return legacy

    def _find_content_items(self) -> list[dict[str, Any]]:
        """Extract content items from Alto files for this issue.

        For KBR data without OLR (Optical Layout Recognition at article level),
        we create content items for:
        1. Page-level content items containing all TextBlocks (excluding tables)
        2. Image content items for Illustration elements
        3. Table content items for ComposedBlock/TextBlock with TYPE=table
           (tables nested in tables are not duplicated)

        Coordinates of image and table CIs are rescaled to the image space.

        Returns:
            list[dict[str, Any]]: List of content item dictionaries
        """
        content_items = []
        # Non-page items counter starts after all page CIs (num_pages + 1)
        ci_counter = len(self.pages)

        def is_table(tag) -> bool:
            return tag.name in ("ComposedBlock", "TextBlock") and (
                (tag.get("TYPE") or "").lower() == "table"
            )

        for page in sorted(self.pages, key=lambda x: x.number):
            page_num_str = str(page.number).zfill(4)
            ratio = self.page_ratios.get(page.number, (1.0, 1.0))

            try:
                alto_soup = page.xml
            except Exception as e:
                msg = f"Failed to parse Alto file for page {page.number}: {e}"
                self._notes.append(msg)
                logger.error(msg)
                continue

            print_space = alto_soup.find("PrintSpace")
            if not print_space:
                msg = f"No PrintSpace found in Alto file for page {page.number}"
                self._notes.append(msg)
                logger.warning(msg)
                continue

            lang = self._detect_language(alto_soup)
            legacy = self._legacy_common(page)

            # === 1. Page-level content item: all TextBlocks that are not (in) tables ===
            text_blocks = [
                tb
                for tb in print_space.find_all("TextBlock")
                if not is_table(tb) and tb.find_parent(is_table) is None
            ]
            content_items.append(
                {
                    "m": {
                        "id": f"{self.id}-i{page_num_str}",
                        "tp": "page",
                        "lg": lang,
                        "pp": [page.number],
                    },
                    "l": {
                        "id": f"{self.id}-{page.filename}",
                        "parts": [
                            {
                                "comp_id": tb.get("ID"),
                                "comp_role": "body",
                                "comp_fileid": page.filename,
                                "comp_page_no": page.number,
                            }
                            for tb in text_blocks
                            if tb.get("ID")
                        ],
                        **legacy,
                    },
                }
            )

            # === 2. Image content items (Illustration elements) ===
            for illustration in print_space.find_all("Illustration"):
                illus_id = illustration.get("ID")
                if not illus_id:
                    continue
                coords = self._coords(illustration, ratio, f"Illustration {illus_id}")
                ci_counter += 1
                image_ci = {
                    "m": {
                        "id": f"{self.id}-i{str(ci_counter).zfill(4)}",
                        "tp": "image",
                        "lg": None,
                        "pp": [page.number],
                        "iiif_link": os.path.join(page.iiif_img_base_uri, IIIF_SUFFIX),
                    },
                    "l": {
                        "id": f"{self.id}-{page.filename}",
                        "parts": [
                            {
                                "comp_id": illus_id,
                                "comp_role": "image",
                                "comp_fileid": page.filename,
                                "comp_page_no": page.number,
                            }
                        ],
                        **legacy,
                    },
                }
                if coords:
                    image_ci["m"]["c"] = coords
                content_items.append(image_ci)

            # === 3. Table content items ===
            for table in print_space.find_all(is_table):
                table_id = table.get("ID")
                # skip tables nested in other tables, the outer one covers them
                if not table_id or table.find_parent(is_table) is not None:
                    continue
                coords = self._coords(table, ratio, f"table {table_id}")
                ci_counter += 1
                table_ci = {
                    "m": {
                        "id": f"{self.id}-i{str(ci_counter).zfill(4)}",
                        "tp": "table",
                        "lg": lang,
                        "pp": [page.number],
                    },
                    "l": {
                        "id": f"{self.id}-{page.filename}",
                        "parts": [
                            {
                                "comp_id": table_id,
                                "comp_role": "table",
                                "comp_fileid": page.filename,
                                "comp_page_no": page.number,
                            }
                        ],
                        **legacy,
                    },
                }
                if coords:
                    table_ci["m"]["c"] = coords
                content_items.append(table_ci)

        msg = (
            f"Created {len(content_items)} content items for issue {self.id}: "
            f"{sum(1 for ci in content_items if ci['m']['tp'] == 'page')} pages, "
            f"{sum(1 for ci in content_items if ci['m']['tp'] == 'image')} images, "
            f"{sum(1 for ci in content_items if ci['m']['tp'] == 'table')} tables"
        )
        logger.debug(msg)

        # set the reading order of all content items
        if content_items:
            reading_order = get_reading_order(content_items)
            for ci in content_items:
                ci["m"]["ro"] = reading_order[ci["m"]["id"]]

        return content_items

    @staticmethod
    def _coords(element, ratio: tuple[float, float], label: str) -> list[int] | None:
        """Distill the coordinates of an element and rescale them to image space."""
        try:
            return scale_coordinates(alto.distill_coordinates(element), ratio)
        except (TypeError, ValueError) as e:
            logger.warning("Invalid coordinates for %s: %s", label, e)
            return None

    def _detect_language(self, alto_soup: BeautifulSoup) -> str:
        """Detect language from ALTO XML.

        Tries to infer the dominant page language from TextBlock elements.

        Args:
            alto_soup (BeautifulSoup): Parsed ALTO XML document

        Returns:
            str: Detected language code or 'fr' as default (KBR is primarily French)
        """
        counts: Counter[str] = Counter()
        first_seen: list[str] = []

        for text_block in alto_soup.find_all("TextBlock"):
            lang = text_block.get("language")
            if not lang:
                continue

            normalized_lang = lang.lower().split("-")[0][:2]
            counts[normalized_lang] += 1
            if normalized_lang not in first_seen:
                first_seen.append(normalized_lang)

        if counts:
            preferred_order = {lang: idx for idx, lang in enumerate(first_seen)}
            return min(
                counts,
                key=lambda lang: (-counts[lang], preferred_order[lang]),
            )

        # Default to French for KBR (Belgian newspapers)
        return "fr"

    def _parse_mets(self) -> None:
        """Parse issue metadata and create content items.

        KBR data doesn't have METS files, so the issue data is created
        directly from the ALTO files and the index/title metadata.
        """
        content_items = self._find_content_items()

        self.issue_data = {
            "id": self.id,
            "ts": timestamp(),
            "st": SourceType.NP.value,
            "sm": SourceMedium.PT.value,
            "olr": False,  # KBR format doesn't have OLR annotations
            "i": content_items,
            "pp": [p.id for p in sorted(self.pages, key=lambda x: x.number)],
            "n": self._notes,
        }
        if self.media_title_variant:
            # only defined when the title is known in the titles metadata file
            self.issue_data["media_title_variant"] = self.media_title_variant

        logger.info(
            "Parsed issue %s: %s pages, %s content items",
            self.id,
            len(self.pages),
            len(content_items),
        )
