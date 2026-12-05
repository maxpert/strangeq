// journalCastagnoliUpdate below is copied from Go's hash/crc32/crc32_arm64.s:
// Copyright 2017 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the Go LICENSE file
// (https://go.dev/LICENSE).

#include "textflag.h"

// journalCastagnoli3Way runs three independent CRC32C chains over the
// consecutive blocks p[0:k], p[k:2k] and p[2k:3k]. It mirrors the stdlib's
// amd64 castagnoliSSE42Triple (hash/crc32/crc32_amd64.s): one CRC32CX chain is
// latency-bound, so interleaving three chains fills the CRC unit. CRCs are
// non-inverted: chain A starts from crc, chains B and C from 0, and the Go
// caller combines them. k must be a non-zero multiple of 16 and len(p) must
// be at least 3k.

// func journalCastagnoli3Way(crc uint32, p []byte, k int) (retA, retB, retC uint32)
TEXT ·journalCastagnoli3Way(SB),NOSPLIT,$0-52
	MOVWU	crc+0(FP), R9
	MOVD	ZR, R10
	MOVD	ZR, R11
	MOVD	p_base+8(FP), R1
	MOVD	k+32(FP), R4
	ADD	R4, R1, R2 // block B
	ADD	R4, R2, R3 // block C

loop:
	LDP.P	16(R1), (R5, R6)
	LDP.P	16(R2), (R7, R8)
	LDP.P	16(R3), (R12, R13)
	CRC32CX	R5, R9
	CRC32CX	R7, R10
	CRC32CX	R12, R11
	CRC32CX	R6, R9
	CRC32CX	R8, R10
	CRC32CX	R13, R11
	SUBS	$16, R4, R4
	BNE	loop

	MOVWU	R9, retA+40(FP)
	MOVWU	R10, retB+44(FP)
	MOVWU	R11, retC+48(FP)
	RET

// journalCastagnoliUpdate is the stdlib's single-chain arm64 castagnoliUpdate
// (hash/crc32/crc32_arm64.s), used for inputs shorter than three blocks and
// for the tail. The CRC is non-inverted.

// func journalCastagnoliUpdate(crc uint32, p []byte) uint32
TEXT ·journalCastagnoliUpdate(SB),NOSPLIT,$0-36
	MOVWU	crc+0(FP), R9
	MOVD	p_base+8(FP), R13
	MOVD	p_len+16(FP), R11

update:
	CMP	$16, R11
	BLT	less_than_16
	LDP.P	16(R13), (R8, R10)
	CRC32CX	R8, R9
	CRC32CX	R10, R9
	SUB	$16, R11
	JMP	update

less_than_16:
	TBZ	$3, R11, less_than_8
	MOVD.P	8(R13), R10
	CRC32CX	R10, R9

less_than_8:
	TBZ	$2, R11, less_than_4
	MOVWU.P	4(R13), R10
	CRC32CW	R10, R9

less_than_4:
	TBZ	$1, R11, less_than_2
	MOVHU.P	2(R13), R10
	CRC32CH	R10, R9

less_than_2:
	TBZ	$0, R11, done
	MOVBU	(R13), R10
	CRC32CB	R10, R9

done:
	MOVWU	R9, ret+32(FP)
	RET
