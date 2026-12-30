# Form 0X: the privacy official's sign-off of the tier 0x export form (DRAFT)

> **Draft for counsel, 2026-12-08. Not legal advice, and not a form the delivery team gives a buyer as it stands.**
> It shows what a buyer's privacy official should decide, and sign, before tier 0 views of the buyer's data leave
> its organization for the vendor's support ([DEBUG-ACCESS.md](../DEBUG-ACCESS.md) §5.2, build step DA4). Blanks
> are `[●]`; notes in this kind of box are for the drafter and come out of the signed copy.

Buyer's reference for this sign-off: `[●]`, a record number in the buyer's own records: a letter or digit, then
letters, digits and `. _ : / -`, 64 at most (no names).

This reference is set as `sdh.control.debug.export-sign-off` on each stage below
([CONTROL-API-DEPLOYMENT.md](../security/CONTROL-API-DEPLOYMENT.md) §4). Until it is set, the product refuses the
export form (`export-form-not-signed-off`). Once set, the product puts it in every tier 0x export and in the export's
audit event (`sdh.tier=0x`, `sdh.sign_off`). Unsetting it withdraws this sign-off for new exports.

## 1. What is signed off

| | |
|---|---|
| Organization | `[●]` |
| Pipelines and stages | `[pipeline]`: `convert`, `transform` (the stages that give tier 0) |
| Product release reviewed | `[version]`; its release notes, and DEBUG-ACCESS.md §5.1 and §5.2 as of that release |
| Recipient | `[vendor]`, under the business associate agreement `[reference]` and its debugging-support schedule `[reference]`, clause DS-9 |
| Where the recipient's engineers work from | `[countries]`; if outside the pipeline's data boundary, allowed by `[reference]`, which each export gives (DATA-BOUNDARY-GUIDE.md §8) |

## 2. What a tier 0x export holds

The product gives four tier 0 views in the export form, each on request by a person with `data.shape`, audited,
sealed to that person's registered key:

| View | Holds |
|---|---|
| One failed record's shape | each element and attribute path and how often it occurs; each value as a masked form (`99/99/9999`, `A`), its length's bucket and its text features (markup, delimiters, control characters, encoding flags, embedded payloads, value-like tokens); template IDs, HL7's structural attributes and OIDs under HL7's public arcs as written |
| One item's read coverage | each input path with how many values it held and how many the mapping read, tested, hashed or left; which input paths fed which output paths; the output's resource types and repeated identifier systems, counted; each record's outcome by record number; the mapping set's version |
| The shapes of a span's failures, summed | as one record's shape, each entry with how many records had it; entries seen in fewer than 11 records left out |
| The read coverage of a span's items, summed | as one item's coverage, summed, with the same rule |

**It doesn't hold:** any value but those above (no name, date, identifier, address, free text or code, each
masked); the item's ID or any other link to the item; a facility's or issuer's OID (masked); any record or item
with a restrictive security label (refused, or left out of a sum and counted).

> Drafting note: the export form is the tier 0 view with its sign-off's reference added. It is not a separate,
> more aggressive de-identification. If the official wants less in it (no exact counts, no record numbers), that
> is a product change to ask for, not something this form can set.

## 3. What can still be learned from it

The privacy official weighs these before choosing in §4:

- **A view of one record or item is about one person,** though unlinked: "14 medications, a pregnancy observation,
  an implant" is health information.
- **Masks still say things:** `999-99-9999` in a free-text field says an SSN-like value is there; a rare
  structure, or unusual lengths, can narrow who the person is when the recipient knows the source.
- **Template IDs** name the software and versions that wrote the document, so they can point to the sender.
- **Exact counts** of paths, and record numbers, are kept.
- **Sums** leave out what fewer than 11 records or items have, but a small or homogeneous span can still describe
  a small group.

## 4. Determination (choose one)

- [ ] **(a) Handled as PHI.** A tier 0x export is PHI disclosed to the vendor as the buyer's business associate,
  under the BAA and schedule DS clause DS-9, minimum necessary for the vendor's support. *(Recommended unless an
  expert determination is made.)*
- [ ] **(b) De-identified by expert determination** (§ 164.514(b)(1)): the expert's report `[reference]`, dated
  `[●]`, covering this release's export form and the conditions in §5.
- [ ] **(c) Other:** `[●]`.

The product makes no claim that its export form meets the Safe Harbor method (§ 164.514(b)(2)).

## 5. Conditions

1. **Who may export:** only people with `data.shape` in the buyer's identity provider; each export audited.
2. **Before it is sent:** the person who exported it opens it, reads it or puts it through the buyer's DLP check,
   and confirms it holds nothing outside §2 ([HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md) §9).
3. **How it is sent:** only through the support channel named in schedule DS, Annex B, to the vendor's Named
   Engineers; attached to the support ticket, never pasted into its text.
4. **At the vendor:** kept only for the fault's ticket, deleted within `[30 days]` of it closing (DS-9.2), never
   disclosed further.
5. **Records:** the ticket cites this sign-off's reference; the audit journal holds each export, with it.
6. **Restricted data:** a record with a restrictive security label is never exported in this form; 42 CFR Part 2
   records need `[the program's consent | are excluded]` (`[●]`).

## 6. Review

| | |
|---|---|
| In force from | `[●]` |
| Review by | `[●]`, 12 months at most, and before deploying any release whose notes say tier 0 or tier 0x changed |
| Withdrawn | by unsetting `sdh.control.debug.export-sign-off` and telling the vendor; date: |

## 7. Signatures

| Privacy official (signs off) | Security official (acknowledges the setting and the audit) |
|---|---|
| Name: | Name: |
| Signature: | Signature: |
| Date: | Date: |

> Drafting note: the signed form is filed in the buyer's privacy records, and its reference entered in the buyer's
> agreements register ([AGREEMENTS-REGISTER.md](AGREEMENTS-REGISTER.md)) as kind **0X**. Only the reference goes
> into the product and the tickets.
