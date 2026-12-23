// Package one runs a command as if every attached computer were this one.
//
// Home is where the command was typed. The command itself runs here; each
// program it starts may run here or on an attached computer (package body),
// which sees home's files as they stood when that program started. What it
// wrote is made at home only when it has ended well and everything it read is
// still the same; otherwise it runs again here. So a computer that is slow,
// lost or wrong costs time and nothing else.
package one
