bump: patch
Ranked retrieval has a third analyzer, `unicode2`, selected by name: it ignores case (`strasse` finds `Straße`), finds
Han and kana words inside longer text, and matches the last word of a query as a prefix. `unicode1` stays the default.
It does not yet normalize composed and decomposed accents.
