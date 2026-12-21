//go:build darwin && !fsd_poll

#include "go_asm.h"
#include "textflag.h"

TEXT fsd_dlopen_trampoline<>(SB), NOSPLIT, $0-0
	JMP	fsd_dlopen(SB)

GLOBL	·dlopenAddr(SB), RODATA, $8
DATA	·dlopenAddr(SB)/8, $fsd_dlopen_trampoline<>(SB)

TEXT fsd_dlsym_trampoline<>(SB), NOSPLIT, $0-0
	JMP	fsd_dlsym(SB)

GLOBL	·dlsymAddr(SB), RODATA, $8
DATA	·dlsymAddr(SB)/8, $fsd_dlsym_trampoline<>(SB)

// FSEventStreamCreate takes its latency as a double in D0, which the
// runtime's C call path leaves unset; zero it and tail-call the function.
TEXT fsd_create_trampoline<>(SB), NOSPLIT|NOFRAME, $0-0
	FMOVD	ZR, F0
	MOVD	·fseventsStreamCreateFn(SB), R16
	JMP	(R16)

GLOBL	·fseventsCreateAddr(SB), RODATA, $8
DATA	·fseventsCreateAddr(SB)/8, $fsd_create_trampoline<>(SB)

TEXT fsd_noop<>(SB), NOSPLIT|NOFRAME, $0-0
	RET

GLOBL	·fseventsNoopAddr(SB), RODATA, $8
DATA	·fseventsNoopAddr(SB)/8, $fsd_noop<>(SB)

// FSEventStreamCallback, run by libdispatch on a thread Go does not own.
// It never enters Go: it records the batch in the shared block, wakes the
// Go reader through a pipe and blocks until the reader has consumed it,
// which keeps the event path strings alive while Go reads them.
// AAPCS64 arguments: R0 stream, R1 info, R2 count, R3 paths, R4 flags, R5 ids.
TEXT fsd_callback<>(SB), NOSPLIT|NOFRAME, $0-0
	STP.W	(R29, R30), -32(RSP)
	MOVD	RSP, R29
	MOVD	R19, 16(RSP)
	MOVD	R1, R19
	MOVD	R2, fseventsShared_n(R19)
	MOVD	R3, fseventsShared_paths(R19)
	MOVD	R4, fseventsShared_flags(R19)
	MOVD	R5, fseventsShared_ids(R19)
	MOVD	fseventsShared_fd(R19), R0
	ADD	$fseventsShared_wake, R19, R1
	MOVD	$1, R2
	MOVD	fseventsShared_write(R19), R16
	CALL	(R16)
	MOVD	fseventsShared_sem(R19), R0
	MOVD	$-1, R1
	MOVD	fseventsShared_wait(R19), R16
	CALL	(R16)
	MOVD	16(RSP), R19
	LDP.P	32(RSP), (R29, R30)
	RET

GLOBL	·fseventsCallbackAddr(SB), RODATA, $8
DATA	·fseventsCallbackAddr(SB)/8, $fsd_callback<>(SB)
