# Only RECORD and BATCH acknowledgement modes

ORKA depends on knowing when progress is saved, so it supports Spring's `RECORD` and `BATCH` modes and refuses to start with any other. Manual modes let the handler save progress past an event that ORKA is about to hold, and the time and count modes add cases with no benefit.
