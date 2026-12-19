package main

import "github.com/mrchypark/rhiza/internal/hainit"

func preparePVC(dir, message string) error {
	return hainit.PreparePVC(dir, message)
}

func awaitPVC(dir, roster, output string) error {
	return hainit.AwaitPVC(dir, roster, output)
}
