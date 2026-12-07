from text_preparation.importers import generic_importer
from text_preparation.importers.kbr.classes import KbrNewspaperIssue
from text_preparation.importers.kbr import detect

if __name__ == "__main__":
    # `base_dir` must be the directory containing `KBR/` (the index `local_path`
    # entries start with `KBR/`), e.g. /mnt/project_impresso/original
    generic_importer.main(KbrNewspaperIssue, detect.detect_issues, detect.select_issues)
