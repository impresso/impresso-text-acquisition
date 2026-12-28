"""Unit tests for the line coordinates in the rebuilt format of paper content items."""

from text_preparation.rebuilders.paper_rebuilders import recompose_ci_from_page_solr


def token(text, box, **kwargs):
    return {"tx": text, "c": box, **kwargs}


def region(*lines):
    return {"c": [0, 0, 500, 500], "p": [{"l": list(lines)}]}


def rebuild(*pages):
    page_numbers = list(range(1, len(pages) + 1))
    ci = {"ci_id": "GDL-1900-01-01-a-i0001", "pp": page_numbers, "lg": "fr"}
    return recompose_ci_from_page_solr(ci, {"m": {"pp": page_numbers}, "pprr": list(pages)})


def test_one_box_per_line_break_over_several_pages():
    rebuilt = rebuild(
        [
            region(
                {
                    "c": [10, 10, 200, 20],
                    "t": [token("Un", [12, 11, 20, 18]), token("mot", [40, 11, 30, 18])],
                },
                {"c": [10, 40, 200, 20], "t": [token("deux", [12, 41, 40, 18])]},
            )
        ],
        [region({"c": [5, 5, 100, 20], "t": [token("trois", [6, 6, 50, 18])]})],
    )

    assert rebuilt["ft"] == "Un mot deux trois "
    assert [page["l"] for page in rebuilt["ppreb"]] == [
        [[10, 10, 200, 20], [10, 40, 200, 20]],
        [[5, 5, 100, 20]],
    ]
    assert len(rebuilt["lb"]) == 3


def test_hyphenated_word_keeps_both_lines():
    rebuilt = rebuild(
        [
            region(
                {"c": [10, 10, 200, 20], "t": [token("jour-", [12, 11, 40, 18], hy=True)]},
                {"c": [10, 40, 200, 20], "t": [token("nal", [12, 41, 30, 18], nf="journal")]},
            )
        ]
    )

    assert rebuilt["ft"] == "journal "
    assert rebuilt["ppreb"][0]["l"] == [[10, 10, 200, 20], [10, 40, 200, 20]]
    assert len(rebuilt["lb"]) == 2


def test_line_without_box_uses_its_tokens():
    rebuilt = rebuild(
        [region({"t": [token("Un", [12, 14, 20, 18]), token("mot", [40, 11, 30, 18])]})]
    )

    assert rebuilt["ppreb"][0]["l"] == [[12, 11, 58, 21]]


def test_line_without_line_break_gets_no_box():
    # no line offset is written if the last token has no coordinates
    rebuilt = rebuild(
        [region({"c": [10, 10, 200, 20], "t": [token("Un", [12, 11, 20, 18]), {"tx": "mot"}]})]
    )

    assert rebuilt["lb"] == []
    assert rebuilt["ppreb"][0]["l"] == []
