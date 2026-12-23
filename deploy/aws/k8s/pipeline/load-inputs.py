"""Makes the AWS PoC load test's inputs (deploy/aws/k8s/pipeline/load-test.sh). Only test documents with no PHI:

- Clean documents: mapping's 30 test documents (healthcare-data-transformer transform-stage/target/test-documents,
  synthetic, de-identified or HL7 examples), each copied COPIES times. A copy is made unique by an element of the
  load test's own namespace before its end tag, <sdhLoadCopy xmlns="urn:sdh-poc:load" run="<run>" copy="c<n>"/>:
  record IDs are keyed hashes of content, and are the records' Kafka keys, so identical copies would share a
  partition at every stage. Not a comment, as until 2026-11-15: the convert stage's JSON keeps elements it doesn't
  know but no comments, so transform's copies were identical again. The mapping reads no such element, so a copy's
  bundle or failure is the original's (checked for all 30 on 2026-11-15); it changes no line, so mapping's expected
  issues (lines and columns) still apply, and the gold check (GoldCheck) strips it to name the document. Half of them fail the US Core set's data checks
  (mapping's baseline), so the transform stage's fail store is exercised at volume.
- Error inputs: the file connector's demo files (file-connector DemoFiles), built exactly as it builds them from
  connector-core's sample documents, ERROR_COPIES of each, each copy tagged in its titles as DemoFiles tags them:
    batch      a batch of 3 documents (master, USCDI, Epic): the split stage cuts it into 3 records;
    bad-doc    a batch whose middle document has an undeclared &nbsp;: the convert stage fails that record
               (CONVERT_XML_MALFORMED), the other two pass;
    truncated  a batch cut off part-way through its second document: the split stage fails the item
               (PARSE_UNBALANCED_ELEMENT) after storing the first;
    utf16      a UTF-16 document: the split stage fails it at once (PARSE_XML_UNSUPPORTED_ENCODING);
    resend     the same bytes as one of the clean copies, under another key: landed as an item of its own with an
               item.duplicate_content warning, and processed again.

Or, with CSV_ROWS above 0, CSV items for the split stage's fan-out (docs/PERFORMANCE.md §13.2): COPIES items of
CSV_ROWS rows each, under a header (seq,item,text), each row about 200 bytes of synthetic text (a sequence number,
the item's name and letters: no PHI), so every row of every item differs. No error inputs (ERROR_COPIES must be 0).

With DISTINCT (docs/AWS-SESSION-PLAN.md, P1), each clean copy is also a document of its own, of a patient it shares with
few others or with many. The mapping ignores the marker, so without this gold's bundles, and their record IDs, are the
same for every copy. The document's own ID, its setId and its patient's IDs, wherever it repeats them, take a suffix:
-sdhload-<run's digest>-c<n> for the document, n counting the clean files, and -p<n> for the patient; an ID that is a
root alone takes that text as its extension. Of each test document, the first tenth of the copies (HEAVY_SHARE) are all
patient 0's, a patient with many documents; the rest go PER_PATIENT to a patient. GoldCheck takes the suffixes off to
name a document. The manifest counts the patients, and lists those with many documents by the IDs given to them
(synthetic), for restrictions and patient lookups to name.

Writes the files to OUT (named by number, never by document) and OUT/manifest.json (what was made, for the report).

Usage: python3 -I load-inputs.py OUT RUN COPIES ERROR_COPIES TEST_DOCUMENTS SAMPLES [CSV_ROWS [DISTINCT]]
       DISTINCT is 1 or 0 (the default).
"""
import hashlib
import json
import os
import re
import sys

UTF8_DECLARATION = '<?xml version="1.0" encoding="UTF-8"?>\n'
BATCH_START = '<batch xmlns="urn:hl7-org:v3">\n'


def document(path):
    """As DemoFiles.document: the sample's text, without a byte-order mark or XML declaration."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    if text.startswith("﻿"):
        text = text[1:]
    if text.startswith("<?xml"):
        text = text[text.index("?>") + 2:].lstrip()
    return text


def tagged(doc, tag):
    """As DemoFiles.tagged: the first title gets the tag."""
    return doc.replace("</title>", " [demo " + tag + "]</title>", 1)


def single(doc):
    return (UTF8_DECLARATION + doc).encode("utf-8")


def batch(*docs):
    text = UTF8_DECLARATION + BATCH_START
    for doc in docs:
        text += doc.strip() + "\n"
    return (text + "</batch>\n").encode("utf-8")


def unclosed_batch(complete, cut_off):
    return (UTF8_DECLARATION + BATCH_START + complete.strip() + "\n" + cut_off).encode("utf-8")


def utf16(doc):
    return ("﻿" + '<?xml version="1.0" encoding="UTF-16"?>\n' + doc).encode("utf-16-le")


# Of each test document's copies, the share given to one patient, and how many each other patient is given.
HEAVY_SHARE = 0.1
PER_PATIENT = 5

COMMENT = re.compile(rb"<!--.*?-->", re.S)
IDENTIFIER = re.compile(rb"<(?:id|setId)\b[^>]*>")
EXTENSION = re.compile(rb"(\bextension\s*=\s*)([\"'])([^\"']+)\2")
PERSON = re.compile(rb"<patient[\s>]")
ROOT = re.compile(rb"\broot\s*=\s*([\"'])([^\"']+)\1")


def patient_of(copy, copies):
    """The patient a copy is given: 0 for the first tenth, then PER_PATIENT copies to each."""
    heavy = int(copies * HEAVY_SHARE)
    return 0 if copy < heavy else 1 + (copy - heavy) // PER_PATIENT


def named(element):
    """What an ID element identifies, its root and extension; None for one that identifies nothing."""
    root, extension = ROOT.search(element), EXTENSION.search(element)
    if root is None and extension is None:
        return None
    return root and root.group(2), extension and extension.group(3)


def places(data):
    """Where a document names itself, and where its patients: two lists of (start, end), comments passed over.

    Its own IDs are the header's before the first recordTarget, its patients' those of each patientRole. Anywhere else
    the document repeats one (a parentDocument that is itself, say) is a place too, so it still means the same."""
    blank = COMMENT.sub(lambda m: b" " * len(m.group()), data)
    everywhere = [(m.span(), named(m.group())) for m in IDENTIFIER.finditer(blank)]
    first = blank.find(b"<recordTarget")
    targets = []
    at = first
    while at >= 0:
        end = blank.index(b"</recordTarget>", at)
        person = PERSON.search(blank, at, end)
        targets.append((at, person.start() if person else end))
        at = blank.find(b"<recordTarget", end)
    own = {what for (start, _), what in everywhere if start < first and what}
    patients = {what for (start, _), what in everywhere if what and any(a < start < b for a, b in targets)} - own
    return ([span for span, what in everywhere if what in own], [span for span, what in everywhere if what in patients])


def suffixed(element, suffix):
    """An ID element with the suffix on its extension, or as its extension; as it was if it identifies nothing."""
    if EXTENSION.search(element):
        return EXTENSION.sub(lambda m: m.group(1) + m.group(2) + m.group(3) + b"-" + suffix + m.group(2), element,
                             count=1)
    root = ROOT.search(element)
    if root is None:
        return element
    return element[:root.end()] + b' extension="' + suffix + b'"' + element[root.end():]


def distinct(data, own, patients, run, number, patient):
    """The document with the places it names itself and its patients (places) made this file's and this patient's, and
    the patients' IDs as they are now."""
    digest = hashlib.sha256(run.encode()).hexdigest()[:8]
    edits = [(span, ("sdhload-%s-c%d" % (digest, number)).encode(), False) for span in own]
    edits += [(span, ("sdhload-%s-p%d" % (digest, patient)).encode(), True) for span in patients]
    given, parts, at = set(), [], 0
    for (start, end), suffix, person in sorted(edits):
        element = suffixed(data[start:end], suffix)
        if person:
            given.add(tuple(part.decode() for part in named(element)))
        parts += [data[at:start], element]
        at = end
    return b"".join(parts + [data[at:]]), tuple(sorted(given))


LETTERS = "abcdefghijklmnopqrstuvwxyz" * 16


def csv_item(run, c, rows):
    """One CSV item: a header, then rows of about 200 bytes, each unique (its number and the item's name)."""
    lines = ["seq,item,text"]
    for i in range(rows):
        lines.append("%d,%s-c%d,%s" % (i, run, c, LETTERS[i % 26:i % 26 + 170]))
    return ("\r\n".join(lines) + "\r\n").encode("ascii")


def main():
    out, run, copies, error_copies, test_documents, samples = sys.argv[1:7]
    copies, error_copies = int(copies), int(error_copies)
    csv_rows = int(sys.argv[7]) if len(sys.argv) > 7 else 0
    make_distinct = len(sys.argv) > 8 and sys.argv[8] == "1"
    os.makedirs(out, exist_ok=False)
    manifest = {"run": run, "copies": copies, "error_copies": error_copies, "files": 0, "bytes": 0,
                "clean": {}, "errors": {}}

    def write(name, data):
        with open(os.path.join(out, name), "wb") as f:
            f.write(data)
        manifest["files"] += 1
        manifest["bytes"] += len(data)

    if csv_rows > 0:
        if error_copies != 0:
            sys.exit("load-inputs.py: CSV items take no error inputs (ERROR_COPIES 0)")
        for c in range(copies):
            write("c%06d.csv" % c, csv_item(run, c, csv_rows))
        manifest["clean"] = {"csv-%d-rows" % csv_rows: copies}
        manifest["csv_rows"] = csv_rows
        manifest["records"] = copies * csv_rows
        manifest["resent"] = {}
        with open(os.path.join(out, "manifest.json"), "w") as f:
            json.dump(manifest, f, indent=1, sort_keys=True)
        return

    names = sorted(n[:-4] for n in os.listdir(test_documents) if n.endswith(".xml"))
    first_copies = []
    patients, many = {}, set()
    for k, name in enumerate(names):
        with open(os.path.join(test_documents, name + ".xml"), "rb") as f:
            original = f.read()
        end = original.rindex(b"</ClinicalDocument>")
        own, people = places(original) if make_distinct else ([], [])
        for c in range(copies):
            marker = ('<sdhLoadCopy xmlns="urn:sdh-poc:load" run="%s" copy="c%d"/>' % (run, c)).encode("ascii")
            data = original[:end] + marker + original[end:]
            if make_distinct:
                patient = patient_of(c, copies)
                data, key = distinct(data, own, people, run, c * len(names) + k, patient)
                if key:
                    patients.setdefault(key, []).append(name)
                if key and patient == 0:
                    many.add(key)
            write("c%04d-%02d.xml" % (c, k), data)
            if c == 0:
                first_copies.append(data)
        manifest["clean"][name] = copies

    if make_distinct:
        manifest["distinct"] = {"patients": len(patients), "with_many_documents": [
            {"identifiers": [{"root": r, "extension": e} for r, e in key], "documents": len(patients[key]),
             "of": sorted(set(patients[key]))} for key in sorted(many, key=lambda k: (-len(patients[k]), k))]}

    synthea = document(os.path.join(samples, "google-synthea-sample1.xml"))
    alice = document(os.path.join(samples, "alice-newman-uscdi-v3.xml"))
    master = document(os.path.join(samples, "master-ccd.xml"))
    uscdi = document(os.path.join(samples, "uscdi-v3-all-mappings.xml"))
    epic = document(os.path.join(samples, "epic-inpatient-ccd-deidentified.xml"))
    for e in range(error_copies):
        tag = "load %s e%d" % (run, e)
        write("e%03d-batch.xml" % e, batch(tagged(master, tag), tagged(uscdi, tag), tagged(epic, tag)))
        unconvertible = tagged(alice, tag).replace("</title>", "&nbsp;(amended)</title>", 1)
        write("e%03d-bad-doc.xml" % e, batch(tagged(synthea, tag), unconvertible, tagged(uscdi, tag + " b")))
        truncated = master[:master.index(">", len(master) // 2) + 1]
        write("e%03d-truncated.xml" % e, unclosed_batch(tagged(epic, tag), truncated))
        write("e%03d-utf16.xml" % e, utf16(tagged(alice, tag)))
        write("e%03d-resend.xml" % e, first_copies[e % len(first_copies)])
    manifest["errors"] = {kind: error_copies for kind in ("batch", "bad-doc", "truncated", "utf16", "resend")}
    resent = [names[e % len(names)] for e in range(error_copies)]
    manifest["resent"] = {n: resent.count(n) for n in sorted(set(resent))}
    with open(os.path.join(out, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1, sort_keys=True)


if __name__ == "__main__":
    main()
