"""Helper module for the KBR importer."""

import os
import logging
import re
from PIL import Image

from text_preparation.importers.mets_alto.alto import convert_coordinates

# NAS directory with the images and their ``renaming_info.json`` files
# IMAGES_BASE_DIR = ""
# BelgicaPress PDFs embed one scan per page, rendered at this dpi in the PDF (72 pt per inch)
BP_PDF_DPI = 300

_ALTO_PAGE_RE = re.compile(rb"<Page\b[^>]*>")
_PDF_IMG_RE = re.compile(rb"/Subtype\s*/Image")
_PDF_W_RE = re.compile(rb"/Width\s+(\d+)")
_PDF_H_RE = re.compile(rb"/Height\s+(\d+)")
_PDF_BOX_RE = re.compile(rb"/MediaBox\s*\[\s*([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s*\]")

logger = logging.getLogger(__name__)


def get_alto_page_size(xml_path: str) -> tuple[int, int] | None:
    """Read the ``<Page>`` WIDTH and HEIGHT of an ALTO file by only reading its header."""
    try:
        with open(xml_path, "rb") as f:
            header = f.read(16384)
        match = _ALTO_PAGE_RE.search(header)
        if match:
            tag = match.group(0)
            w = re.search(rb'\bWIDTH="([\d.]+)"', tag)
            h = re.search(rb'\bHEIGHT="([\d.]+)"', tag)
            if w and h:
                return int(float(w.group(1))), int(float(h.group(1)))
    except OSError as e:
        logger.warning("Could not read ALTO page size from %s: %s", xml_path, e)
    return None


def get_pdf_page_size(pdf_path: str) -> tuple[int, int] | None:
    """Get the pixel size of the scan of a BelgicaPress single-page PDF, without decoding it.

    The raw bytes are searched for the embedded image dictionary (``/Width``, ``/Height``).
    This is exact (the pixel size of the scan).
    If not found (e.g. compressed object streams), the ``MediaBox`` (in points) is converted
    to pixels with `BP_PDF_DPI`.
    """
    try:
        with open(pdf_path, "rb") as f:
            data = f.read()
    except OSError as e:
        logger.warning("Could not read PDF %s: %s", pdf_path, e)
        return None
    img = _PDF_IMG_RE.search(data)
    if img:
        # the image dictionary surrounding the /Subtype /Image key (keys may be in any order)
        start = max(data.rfind(b"<<", 0, img.start()), 0)
        end = data.find(b">>", img.end())
        window = data[start : end if end != -1 else img.end() + 500]
        w, h = _PDF_W_RE.search(window), _PDF_H_RE.search(window)
        if w and h:
            return int(w.group(1)), int(h.group(1))
    match = _PDF_BOX_RE.search(data)
    if match:
        x0, y0, x1, y1 = (float(g) for g in match.groups())
        return (
            round((x1 - x0) * BP_PDF_DPI / 72),
            round((y1 - y0) * BP_PDF_DPI / 72),
        )
    return None


def get_image_size(img_path: str) -> tuple[int, int] | None:
    """Get the (width, height) of a source image (JPEG or PDF) without decoding it."""
    if not os.path.isfile(img_path):
        return None
    if img_path.lower().endswith(".pdf"):
        return get_pdf_page_size(img_path)
    try:
        # PIL only reads the header here
        with Image.open(img_path) as img:
            return img.size
    except (OSError, ValueError) as e:
        logger.warning("Could not read image size of %s: %s", img_path, e)
        return None


def scale_coordinates(coords: list[int], ratio: tuple[float, float]) -> list[int]:
    """Rescale ALTO coordinates (x, y, w, h) to image space using the (x, y) ratio.

    Reuses the Luxembourg helper, whose factor is ``res / 254`` (hence ``ratio * 254``).
    """
    if ratio == (1.0, 1.0):
        return coords
    x, y, w, h = coords
    return convert_coordinates(x, y, w, h, ratio[0] * 254, ratio[1] * 254)


def glob_escape(path: str) -> str:
    """Escape glob special characters (e.g. parentheses are fine, brackets are not)."""
    return re.sub(r"([\[\]*?])", r"[\1]", path)
