"""Turns a workspace made from the WSTL set kit's CSV template into the sandbox's set csv-labels: the template's
lab-results mapping, with the row's own security labels read from three columns the template's extract doesn't
have (11 confidentiality, 12 sensitivity, 13 policy; one code each, or empty) through the kit's label helpers
(WSTL-SET-KIT.md §6, rules KIT-6 to KIT-8), on the Patient and on each Observation. scripts/sandbox.sh images runs
it between `wstl-set new` and `wstl-set check`; the transform stage raises the labels to the intake's or facility's
floor (DS4P-TAGGING.md T2), never lowers them.

    python3 -I scripts/csv-labels-set.py <workspace>
"""
import pathlib
import sys

LABELS = '''
// The row's own security labels (WSTL-SET-KIT.md §6), when the extract has the columns: one code each, or empty.
def LabelsOf(row) {
  security[]: kit::Confidentiality(kit::Field(row, 10), kit::At(row, 10, "confidentiality"))
  security[]: kit::Sensitivity(kit::Field(row, 11), kit::At(row, 11, "sensitivity"))
  security[]: kit::Policy(kit::Field(row, 12), kit::At(row, 12, "policy"))
}
'''


def replace(text, old, new):
    """The text with old, found exactly once, replaced: the template changed if it isn't."""
    if text.count(old) != 1:
        sys.exit(f"csv-labels-set.py: the CSV template changed: {old.strip()!r} found {text.count(old)} times")
    return text.replace(old, new)


def main():
    main_wstl = pathlib.Path(sys.argv[1]) / "main.wstl"
    text = main_wstl.read_text()
    anchor = 'def CollectedAt(row) kit::At(row, 9, "collected")\n'
    text = replace(text, anchor, anchor + LABELS)
    text = replace(text, '  resourceType: "Patient"\n  id: kit::Id("Patient", Mrn(row))\n',
                   '  resourceType: "Patient"\n  id: kit::Id("Patient", Mrn(row))\n  meta: LabelsOf(row)\n')
    text = replace(text, '  resourceType: "Observation"\n', '  resourceType: "Observation"\n  meta: LabelsOf(row)\n')
    main_wstl.write_text(text)


if __name__ == "__main__":
    main()
