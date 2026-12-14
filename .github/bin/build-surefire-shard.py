#!/usr/bin/env python3

import argparse
import fnmatch
from pathlib import Path
import sys
import tempfile
import unittest


def discover_test_files(module_dir: Path) -> list[str]:
    """
    Discover test source files matching root pom.xml's Surefire includes/excludes,
    returned as sorted POSIX paths relative to <module>/src/test/java.
    """
    test_src_root = module_dir / "src" / "test" / "java"
    if not test_src_root.is_dir():
        raise ValueError(f"Test source directory not found: {test_src_root}")

    matched: list[str] = []
    for path in sorted(test_src_root.rglob("*.java")):
        if not path.is_file():
            continue
        name = path.name
        included = (
            fnmatch.fnmatch(name, "Test*.java")
            or fnmatch.fnmatch(name, "*Test.java")
            or fnmatch.fnmatch(name, "Benchmark*.java")
        )
        excluded = (
            fnmatch.fnmatch(name, "*jmhTest*.java")
            or fnmatch.fnmatch(name, "*jmhType*.java")
        )
        if included and not excluded:
            matched.append(path.relative_to(test_src_root).as_posix())
    return matched


def compute_shard_partition(
    module_dirs: list[Path], shard_index: int, shard_total: int
) -> tuple[list[str], list[str]]:
    """
    Partition each module's sorted test files round-robin across `shard_total` shards.

    Returns (included_files, excluded_files) as POSIX paths relative to src/test/java.
    Fails closed if arguments are invalid, any module has no tests, any shard gets 0
    tests for a module, or relative paths collide across modules in different shards.
    """
    if shard_total < 2:
        raise ValueError(f"shard_total must be >= 2, got {shard_total}")
    if shard_index < 1 or shard_index > shard_total:
        raise ValueError(
            f"shard_index must be in 1..{shard_total}, got {shard_index}"
        )
    if not module_dirs:
        raise ValueError("At least one module must be provided")

    included_all: list[str] = []
    excluded_all: list[str] = []

    for module_dir in module_dirs:
        test_files = discover_test_files(module_dir)
        if not test_files:
            raise ValueError(f"No matching test files found in {module_dir}")

        included = [
            rel
            for index, rel in enumerate(test_files)
            if index % shard_total == shard_index - 1
        ]
        excluded = [
            rel
            for index, rel in enumerate(test_files)
            if index % shard_total != shard_index - 1
        ]
        if not included:
            raise ValueError(
                f"Shard {shard_index}/{shard_total} has 0 included test files for {module_dir} "
                f"(total discovered: {len(test_files)})"
            )
        if not excluded:
            raise ValueError(
                f"Shard {shard_index}/{shard_total} has 0 excluded test files for {module_dir}"
            )
        included_all.extend(included)
        excluded_all.extend(excluded)

    overlap = set(included_all).intersection(excluded_all)
    if overlap:
        raise ValueError(
            f"Relative test path collision between included and excluded files across modules: {sorted(overlap)}"
        )

    return included_all, sorted(set(excluded_all))


def write_excludes_file(
    out_path: Path,
    modules_raw: str,
    shard_index: int,
    shard_total: int,
    excluded_files: list[str],
) -> None:
    if not excluded_files:
        raise ValueError("Refusing to write an empty Surefire excludes file")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    header = f"# Surefire shard {shard_index}/{shard_total} excludes for {modules_raw}\n"
    out_path.write_text(header + "\n".join(excluded_files) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a deterministic Surefire excludesFile for a test shard."
    )
    parser.add_argument(
        "--modules",
        help="Comma-separated list of Maven module paths (e.g. testing/trino-tests)",
    )
    parser.add_argument("--shard-index", type=int, help="1-based shard index")
    parser.add_argument("--shard-total", type=int, help="Total number of shards (>= 2)")
    parser.add_argument(
        "--excludes-out",
        type=Path,
        help="Path to write the Surefire excludesFile",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Run built-in unit tests instead of generating a shard file",
    )
    args = parser.parse_args()

    if args.test:
        sys.argv = [sys.argv[0]]
        unittest.main()
        return

    if (
        not args.modules
        or args.shard_index is None
        or args.shard_total is None
        or args.excludes_out is None
    ):
        parser.error("--modules, --shard-index, --shard-total, and --excludes-out are required")

    module_dirs = [Path(m.strip()) for m in args.modules.split(",") if m.strip()]
    included, excluded = compute_shard_partition(
        module_dirs, args.shard_index, args.shard_total
    )
    write_excludes_file(
        args.excludes_out, args.modules, args.shard_index, args.shard_total, excluded
    )
    total = len(included) + len(excluded)
    print(
        f"Surefire shard {args.shard_index}/{args.shard_total} for {args.modules}: "
        f"running {len(included)}/{total} test files (excluding {len(excluded)})",
        file=sys.stderr,
    )


class TestBuildSurefireShard(unittest.TestCase):
    def _create_module(self, root: Path, name: str, files: list[str]) -> Path:
        module_dir = root / name
        test_root = module_dir / "src" / "test" / "java"
        for rel in files:
            path = test_root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("// test\n", encoding="utf-8")
        return module_dir

    def test_discover_matches_surefire_rules(self):
        with tempfile.TemporaryDirectory() as tmp:
            mod = self._create_module(
                Path(tmp),
                "mod",
                [
                    "io/trino/TestAlpha.java",
                    "io/trino/BetaTest.java",
                    "io/trino/BenchmarkGamma.java",
                    "io/trino/HelperClass.java",
                    "io/trino/TestFoo_jmhTest.java",
                    "io/trino/BenchmarkBar_jmhType.java",
                ],
            )
            self.assertEqual(
                discover_test_files(mod),
                [
                    "io/trino/BenchmarkGamma.java",
                    "io/trino/BetaTest.java",
                    "io/trino/TestAlpha.java",
                ],
            )

    def test_partition_completeness_and_disjointness(self):
        with tempfile.TemporaryDirectory() as tmp:
            files = [f"io/trino/Test{i:02d}.java" for i in range(11)]
            mod = self._create_module(Path(tmp), "mod", files)
            seen: list[str] = []
            for shard_index in range(1, 5):
                included, excluded = compute_shard_partition([mod], shard_index, 4)
                self.assertEqual(set(included) & set(excluded), set())
                self.assertEqual(set(included) | set(excluded), set(files))
                seen.extend(included)
            self.assertEqual(len(seen), len(files))
            self.assertEqual(sorted(seen), sorted(files))

    def test_fail_closed_on_invalid_inputs_or_empty_shard(self):
        with tempfile.TemporaryDirectory() as tmp:
            mod = self._create_module(
                Path(tmp), "small", ["io/trino/TestOnlyOne.java"]
            )
            with self.assertRaises(ValueError):
                compute_shard_partition([mod], 1, 1)
            with self.assertRaises(ValueError):
                compute_shard_partition([mod], 0, 2)
            with self.assertRaises(ValueError):
                compute_shard_partition([mod], 3, 2)
            with self.assertRaises(ValueError):
                compute_shard_partition([mod], 2, 2)
            with self.assertRaises(ValueError):
                compute_shard_partition([Path(tmp) / "missing"], 1, 2)

    def test_trino_tests_shards_are_complete_and_disjoint(self):
        trino_tests = Path("testing/trino-tests")
        if not (trino_tests / "src/test/java").is_dir():
            self.skipTest("testing/trino-tests not present in cwd")
        expected = discover_test_files(trino_tests)
        spooled_counts = []
        all_included = []
        for shard_index in range(1, 5):
            included, excluded = compute_shard_partition([trino_tests], shard_index, 4)
            self.assertTrue(included)
            self.assertEqual(set(included) & set(excluded), set())
            self.assertEqual(set(included) | set(excluded), set(expected))
            all_included.extend(included)
            spooled_counts.append(sum(1 for f in included if "Spooled" in f))
        self.assertEqual(len(all_included), len(expected))
        self.assertEqual(sorted(all_included), expected)
        print(
            f"testing/trino-tests Spooled class distribution across 4 shards: {spooled_counts}",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
