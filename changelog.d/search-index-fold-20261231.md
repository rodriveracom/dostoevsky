bump: patch
`mem search` matches non-ASCII text regardless of case (`ÉCOLE` finds `école`, `STRASSE` finds `Straße`) and splits on `¿ ¡ « »` and CJK and fullwidth punctuation. The index is rebuilt from the log on first use.
