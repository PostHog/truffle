#!/usr/bin/env python3

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / ".github/bin/trino-release.sh"
REPOSITORY = "111122223333.dkr.ecr.us-east-1.amazonaws.com/posthog-truffle"
MIRROR = "ghcr.io/posthog/truffle"
RAW_DIGEST = "sha256:" + "1" * 64
RELEASE_DIGEST = "sha256:" + "2" * 64

DOCKER = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

path = Path(os.environ["MOCK_REGISTRY"])
state = json.loads(path.read_text())
args = sys.argv[1:]
if args[:3] == ["buildx", "imagetools", "inspect"]:
    reference = args[-1]
    if reference in state.get("unavailable_references", {}):
        print(state["unavailable_references"][reference], file=sys.stderr)
        sys.exit(1)
    if state.get("unavailable"):
        print(state["unavailable"], file=sys.stderr)
        sys.exit(1)
    digest = reference.split("@", 1)[1] if "@" in reference else state["tags"].get(reference)
    if not digest:
        print("manifest unknown", file=sys.stderr)
        sys.exit(1)
    if reference in state.get("readback_mismatch", []):
        digest = "sha256:" + "3" * 64
    print(json.dumps(state["manifests"][digest] if "--raw" in args else digest))
elif args[:3] == ["buildx", "imagetools", "create"]:
    target = args[args.index("--tag") + 1]
    if target in state.get("fail_targets", []):
        print("registry temporarily unavailable", file=sys.stderr)
        sys.exit(1)
    if target.startswith("111122223333.") and target in state["tags"]:
        print("ImageTagAlreadyExistsException", file=sys.stderr)
        sys.exit(1)
    digest = args[-1].split("@", 1)[1]
    if "--annotation" in args:
        digest = "sha256:" + "2" * 64
        annotations = dict(args[i + 1].removeprefix("index:").split("=", 1)
                           for i, item in enumerate(args) if item == "--annotation")
        state["manifests"][digest] = {"annotations": annotations,
            "mediaType": "application/vnd.oci.image.index.v1+json"}
    state["tags"][target] = digest
    state["writes"].append(target)
    path.write_text(json.dumps(state))
else:
    raise RuntimeError(args)
'''


class ReleaseContractTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.registry = self.directory / "registry.json"
        self.registry.write_text(json.dumps({
            "tags": {}, "manifests": {RAW_DIGEST: {
                "mediaType": "application/vnd.oci.image.manifest.v1+json"}}, "writes": []}))
        self.output = self.directory / "output"
        self.output.touch()
        for name, content in {
            "docker": DOCKER,
            "timeout": '#!/bin/sh\nshift\nshift\nexec "$@"\n',
        }.items():
            command = self.directory / name
            command.write_text(content)
            command.chmod(0o755)
        self.sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        count = int(subprocess.check_output(["git", "rev-list", "--first-parent", "--count", "HEAD"], cwd=ROOT, text=True))
        self.tag = f"r{count:012d}-{self.sha[:6]}"
        self.environment = dict(os.environ, PATH=f"{self.directory}:{os.environ['PATH']}",
                                ECR_REPOSITORY=REPOSITORY,
                                MOCK_REGISTRY=str(self.registry), GITHUB_OUTPUT=str(self.output),
                                GITHUB_REPOSITORY="PostHog/truffle", GITHUB_REF="refs/heads/master",
                                GITHUB_EVENT_NAME="push", GITHUB_SHA=self.sha,
                                GITHUB_RUN_ID="12345", GITHUB_RUN_ATTEMPT="1", BUILD_DIGEST=RAW_DIGEST)
        state = self.state()
        state["manifests"][RAW_DIGEST]["annotations"] = {
            "org.opencontainers.image.source": "https://github.com/PostHog/truffle",
            "org.opencontainers.image.revision": self.sha}
        self.registry.write_text(json.dumps(state))

    def run_phase(self, phase, success=True):
        result = subprocess.run(["bash", str(SCRIPT), phase], cwd=ROOT,
                                env=self.environment, capture_output=True, text=True)
        self.assertEqual(result.returncode == 0, success, result.stderr)
        return result

    def state(self):
        return json.loads(self.registry.read_text())

    def test_new_release_and_rerun_preserve_digest_and_provenance(self):
        self.run_phase("prepare")
        self.assertIn(f"ordered-tag={self.tag}\ndigest=\n", self.output.read_text())
        self.run_phase("publish")
        state = self.state()
        self.assertEqual(state["tags"][f"{REPOSITORY}:{self.tag}"], RELEASE_DIGEST)
        self.assertEqual(state["tags"][f"{REPOSITORY}:{self.sha}"], RELEASE_DIGEST)
        self.assertEqual(state["tags"][f"{MIRROR}:{self.tag}"], RELEASE_DIGEST)
        self.assertEqual(state["tags"][f"{MIRROR}:{self.sha}"], RELEASE_DIGEST)
        self.assertEqual(state["manifests"][RELEASE_DIGEST]["annotations"], {
            "org.opencontainers.image.source": "https://github.com/PostHog/truffle",
            "org.opencontainers.image.revision": self.sha})
        self.environment["BUILD_DIGEST"] = ""
        self.environment["GITHUB_RUN_ATTEMPT"] = "2"
        self.environment["READABLE_TAG"] = "test-release"
        self.run_phase("prepare")
        self.assertIn(f"digest={RELEASE_DIGEST}", self.output.read_text())
        self.run_phase("publish")
        state = self.state()
        self.assertEqual(state["writes"].count(f"{REPOSITORY}:{self.tag}"), 1)
        self.assertEqual(state["tags"][f"{MIRROR}:test-release"], RELEASE_DIGEST)
        self.assertNotIn(f"{REPOSITORY}:test-release", state["tags"])
        self.assertEqual(state["writes"].count(f"{REPOSITORY}:{self.sha}"), 1)

    def test_rejects_untrusted_refs_events_and_source_mismatch(self):
        for key, value in [("GITHUB_REF", "refs/heads/feature"),
                           ("GITHUB_EVENT_NAME", "pull_request"),
                           ("GITHUB_REPOSITORY", "someone/truffle"),
                           ("GITHUB_REPOSITORY", "PostHog/trino"),
                           ("GITHUB_SHA", "a" * 40)]:
            with self.subTest(key=key, value=value):
                original = self.environment[key]
                self.environment[key] = value
                try:
                    self.run_phase("publish", success=False)
                finally:
                    self.environment[key] = original
        self.assertEqual(self.state()["writes"], [])

    def test_canonical_ecr_repository_is_required(self):
        for repository in ["", MIRROR, REPOSITORY.replace("us-east-1", "eu-west-1"),
                           REPOSITORY.replace("posthog-truffle", "posthog-trino"), "https://" + REPOSITORY]:
            with self.subTest(repository=repository):
                self.environment["ECR_REPOSITORY"] = repository
                self.run_phase("prepare", success=False)
                self.run_phase("publish", success=False)
        self.assertEqual(self.output.read_text(), "")
        self.assertEqual(self.state()["writes"], [])

    def test_registry_error_is_not_treated_as_absence(self):
        state = self.state()
        state["unavailable"] = "unauthorized: access denied"
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_rejects_existing_release_with_wrong_provenance(self):
        state = self.state()
        state["tags"][f"{REPOSITORY}:{self.tag}"] = RAW_DIGEST
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_readable_alias_cannot_overwrite_an_ordered_release(self):
        for tag in ["r000000000001-abcdef", "a" * 40, "--invalid"]:
            with self.subTest(tag=tag):
                self.environment["READABLE_TAG"] = tag
                self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_generic_not_found_is_not_release_absence(self):
        state = self.state()
        state["unavailable"] = "docker: command not found"
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_docker_manifest_cannot_silently_drop_index_annotations(self):
        state = self.state()
        state["manifests"][RAW_DIGEST]["mediaType"] = "application/vnd.docker.distribution.manifest.v2+json"
        self.registry.write_text(json.dumps(state))
        self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_partial_ecr_publication_recovers_ghcr_without_building(self):
        state = self.state()
        state["fail_targets"] = [f"{MIRROR}:{self.tag}"]
        self.registry.write_text(json.dumps(state))
        self.run_phase("publish", success=False)
        self.assertNotIn("digest=", self.output.read_text())
        state = self.state()
        self.assertEqual(state["tags"][f"{REPOSITORY}:{self.tag}"], RELEASE_DIGEST)
        state["fail_targets"] = []
        self.registry.write_text(json.dumps(state))
        self.environment["BUILD_DIGEST"] = ""
        self.run_phase("prepare")
        self.assertIn(f"digest={RELEASE_DIGEST}\n", self.output.read_text())
        self.run_phase("publish")
        state = self.state()
        self.assertEqual(state["tags"][f"{MIRROR}:{self.sha}"], RELEASE_DIGEST)
        self.assertEqual(state["writes"].count(f"{REPOSITORY}:{self.tag}"), 1)
        self.assertEqual(state["writes"].count(f"{REPOSITORY}:{self.sha}"), 1)

    def test_ordered_lookup_error_cannot_fall_back_to_valid_staging(self):
        state = self.state()
        state["tags"][f"{REPOSITORY}:build-{self.sha}"] = RAW_DIGEST
        state["unavailable_references"] = {f"{REPOSITORY}:{self.tag}": "unauthorized: access denied"}
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.output.read_text(), "")
        self.assertEqual(self.state()["writes"], [])

    def test_invalid_ordered_provenance_cannot_fall_back_to_valid_staging(self):
        state = self.state()
        state["tags"][f"{REPOSITORY}:build-{self.sha}"] = RAW_DIGEST
        state["tags"][f"{REPOSITORY}:{self.tag}"] = RELEASE_DIGEST
        state["manifests"][RELEASE_DIGEST] = {
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "annotations": {"org.opencontainers.image.source": "https://github.com/someone/truffle",
                            "org.opencontainers.image.revision": self.sha}}
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.output.read_text(), "")
        self.assertEqual(self.state()["writes"], [])

    def test_partial_raw_build_recovers_before_ordered_release(self):
        state = self.state()
        state["tags"][f"{REPOSITORY}:build-{self.sha}"] = RAW_DIGEST
        state["fail_targets"] = [f"{REPOSITORY}:{self.tag}"]
        self.registry.write_text(json.dumps(state))
        self.run_phase("publish", success=False)
        self.run_phase("prepare")
        self.assertIn(f"digest=\nbuild-digest={RAW_DIGEST}\n", self.output.read_text())
        state = self.state()
        state["fail_targets"] = []
        self.registry.write_text(json.dumps(state))
        self.run_phase("publish")
        self.assertEqual(self.state()["tags"][f"{MIRROR}:{self.tag}"], RELEASE_DIGEST)

    def test_staged_build_requires_matching_source_provenance(self):
        state = self.state()
        state["tags"][f"{REPOSITORY}:build-{self.sha}"] = RAW_DIGEST
        state["manifests"][RAW_DIGEST]["annotations"]["org.opencontainers.image.revision"] = "a" * 40
        self.registry.write_text(json.dumps(state))
        self.run_phase("prepare", success=False)
        self.run_phase("publish", success=False)
        self.assertEqual(self.state()["writes"], [])

    def test_immutable_alias_conflict_does_not_overwrite(self):
        for repository in [REPOSITORY, MIRROR]:
            with self.subTest(repository=repository):
                state = self.state()
                target = f"{repository}:{self.sha}"
                state["tags"][target] = RAW_DIGEST
                self.registry.write_text(json.dumps(state))
                self.run_phase("publish", success=False)
                state = self.state()
                self.assertEqual(state["tags"][target], RAW_DIGEST)
                self.assertNotIn(target, state["writes"])
                del state["tags"][target]
                self.registry.write_text(json.dumps(state))

    def test_ghcr_readback_mismatch_prevents_state_output(self):
        state = self.state()
        state["readback_mismatch"] = [f"{MIRROR}:{self.tag}"]
        self.registry.write_text(json.dumps(state))
        self.run_phase("publish", success=False)
        self.assertEqual(self.output.read_text(), "")

    def test_readable_ghcr_alias_can_move_but_ecr_stays_immutable(self):
        state = self.state()
        state["tags"][f"{MIRROR}:latest"] = RAW_DIGEST
        self.registry.write_text(json.dumps(state))
        self.environment["READABLE_TAG"] = "latest"
        self.run_phase("publish")
        state = self.state()
        self.assertEqual(state["tags"][f"{MIRROR}:latest"], RELEASE_DIGEST)
        self.assertNotIn(f"{REPOSITORY}:latest", state["tags"])


class ImageBuildContractTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.script = self.directory / "core/docker/build.sh"
        self.script.parent.mkdir(parents=True)
        self.script.write_text((ROOT / "core/docker/build.sh").read_text())
        (self.directory / "pom.xml").write_text("<corretto.release>25.0.0.1.1</corretto.release>\n")
        self.calls = self.directory / "docker-arguments.json"
        self.bin = self.directory / "bin"
        self.bin.mkdir()
        commands = {
            self.directory / "mvnw": '#!/bin/sh\nprintf "test-version\\n"\n',
            self.bin / "docker": '#!/usr/bin/env python3\nimport json, os, sys\nfrom pathlib import Path\nPath(os.environ["BUILD_ARGUMENTS"]).write_text(json.dumps(sys.argv[1:]))\n',
        }
        for name in ["chmod", "cp", "tar", "mv", "rm"]:
            commands[self.bin / name] = '#!/bin/sh\nexit 0\n'
        for command, content in commands.items():
            command.write_text(content)
            command.chmod(0o755)
        self.environment = dict(os.environ, PATH=f"{self.bin}:{os.environ['PATH']}",
                                TMPDIR=str(self.directory), BUILD_ARGUMENTS=str(self.calls),
                                OCI_SOURCE="https://github.com/PostHog/truffle", OCI_REVISION="a" * 40)

    def build(self, *arguments):
        return subprocess.run(["bash", str(self.script), *arguments], env=self.environment,
                              capture_output=True, text=True)

    def test_oci_publication_uses_registry_exporter(self):
        reference = f"{REPOSITORY}:build-12345-1"
        result = self.build("-a", "arm64", "-p", "trino-server-posthog", "-x", "-o", reference)
        self.assertEqual(result.returncode, 0, result.stderr)
        arguments = json.loads(self.calls.read_text())
        self.assertEqual(arguments[:2], ["buildx", "build"])
        self.assertEqual(arguments[arguments.index("--output") + 1], "type=registry,oci-mediatypes=true")
        self.assertIn("--provenance=false", arguments)
        self.assertEqual(arguments[arguments.index("--tag") + 1], reference)
        self.assertNotIn("-t", arguments)
        self.assertIn("JDK_DOWNLOAD_LINK=https://corretto.aws/downloads/resources/25.0.0.1.1/"
                      "amazon-corretto-25.0.0.1.1-linux-aarch64.tar.gz", arguments)
        self.assertEqual(arguments[arguments.index("--platform") + 1], "linux/arm64")
        self.assertIn("manifest:org.opencontainers.image.source=https://github.com/PostHog/truffle", arguments)
        self.assertIn("manifest:org.opencontainers.image.revision=" + "a" * 40, arguments)

    def test_default_local_build_stays_local(self):
        result = self.build("-a", "arm64", "-x")
        self.assertEqual(result.returncode, 0, result.stderr)
        arguments = json.loads(self.calls.read_text())
        self.assertEqual(arguments[0], "build")
        self.assertNotIn("--output", arguments)
        self.assertEqual(arguments[arguments.index("-t") + 1], "trino:test-version-arm64")

    def test_oci_publication_rejects_multiple_architectures_and_local_tests(self):
        for arguments in [("-x", "-o", "test"), ("-a", "arm64", "-o", "test")]:
            with self.subTest(arguments=arguments):
                self.assertNotEqual(self.build(*arguments).returncode, 0)
        self.assertFalse(self.calls.exists())

    def test_oci_publication_rejects_other_image_names_and_base_stage(self):
        for arguments in [("--exact-tag", "test:exact"), ("--base-only",)]:
            with self.subTest(arguments=arguments):
                result = self.build("-a", "arm64", "-x", "-o", "test", *arguments)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("-o cannot be combined", result.stderr)
        self.assertFalse(self.calls.exists())


if __name__ == "__main__":
    unittest.main()
