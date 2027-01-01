bump: patch
`read_batch` in the native clients asks for fewer records once their mean size shows the 8 MiB bound is near, which cuts unnecessary reads when records are consistently large. The window is an estimate: records much larger than those before them can still be read and discarded.
