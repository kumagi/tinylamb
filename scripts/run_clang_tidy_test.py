#!/usr/bin/env python3
"""Regression tests for clang-tidy's reporting of LLVM header diagnostics."""

import unittest

from scripts.run_clang_tidy import read_result


LLVM_WARNING = (
    "/usr/lib/llvm-21/include/llvm/IR/User.h:193:9: error: "
    "Out of bound access [clang-analyzer-security.ArrayBound,-warnings-as-errors]"
)
PROJECT_WARNING = (
    "/repo/expression/jit.cpp:10:5: error: "
    "Unused status [bugprone-unused-return-value,-warnings-as-errors]"
)
COMPILER_ERROR = (
    "/usr/lib/llvm-21/include/llvm/IR/User.h:2:3: error: "
    "Unknown type name [clang-diagnostic-error]"
)


class ClangTidyReportTest(unittest.TestCase):
    def test_only_excluded_llvm_warning_can_clear_failure(self):
        log = f"{LLVM_WARNING}\n1 warning treated as error\n"

        self.assertEqual(read_result(log, 1), ([], 0))

    def test_project_warning_still_fails(self):
        log = f"{LLVM_WARNING}\n{PROJECT_WARNING}\n2 warnings treated as errors\n"

        self.assertEqual(read_result(log, 1), ([PROJECT_WARNING], 1))

    def test_compiler_error_in_llvm_header_still_fails(self):
        log = f"{COMPILER_ERROR}\n"

        self.assertEqual(read_result(log, 1), ([COMPILER_ERROR], 1))

    def test_failure_without_matching_promotion_summary_still_fails(self):
        for summary in ("", "2 warnings treated as errors\n"):
            with self.subTest(summary=summary):
                log = f"{LLVM_WARNING}\n{summary}"

                self.assertEqual(read_result(log, 1), ([], 1))

    def test_signal_exit_still_fails(self):
        log = f"{LLVM_WARNING}\n1 warning treated as error\n"

        self.assertEqual(read_result(log, -9), ([], -9))

    def test_homebrew_llvm_warning_is_excluded(self):
        brew_warn = (
            "/opt/homebrew/opt/llvm/include/llvm/IR/User.h:12:3: error: "
            "Out of bound access [clang-analyzer-security.ArrayBound,-warnings-as-errors]"
        )
        log = f"{brew_warn}\n1 warning treated as error\n"

        self.assertEqual(read_result(log, 1), ([], 0))
