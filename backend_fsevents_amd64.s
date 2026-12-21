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

// FSEventStreamCreate takes its latency as a double in X0, which the
// runtime's C call path leaves unset; zero it and tail-call the function.
TEXT fsd_create_trampoline<>(SB), NOSPLIT|NOFRAME, $0-0
	XORPS	X0, X0
	MOVQ	·fseventsStreamCreateFn(SB), AX
	JMP	AX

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
// SysV arguments: DI stream, SI info, DX count, CX paths, R8 flags, R9 ids.
TEXT fsd_callback<>(SB), NOSPLIT|NOFRAME, $0-0
	PUSHQ	BP
	MOVQ	SP, BP
	PUSHQ	BX
	SUBQ	$8, SP
	MOVQ	SI, BX
	MOVQ	DX, fseventsShared_n(BX)
	MOVQ	CX, fseventsShared_paths(BX)
	MOVQ	R8, fseventsShared_flags(BX)
	MOVQ	R9, fseventsShared_ids(BX)
	MOVQ	fseventsShared_fd(BX), DI
	LEAQ	fseventsShared_wake(BX), SI
	MOVQ	$1, DX
	MOVQ	fseventsShared_write(BX), AX
	CALL	AX
	MOVQ	fseventsShared_sem(BX), DI
	MOVQ	$-1, SI
	MOVQ	fseventsShared_wait(BX), AX
	CALL	AX
	ADDQ	$8, SP
	POPQ	BX
	POPQ	BP
	RET

GLOBL	·fseventsCallbackAddr(SB), RODATA, $8
DATA	·fseventsCallbackAddr(SB)/8, $fsd_callback<>(SB)
