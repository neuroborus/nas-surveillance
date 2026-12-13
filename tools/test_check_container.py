"""Offline regressions for the supervisor container gate."""

from contextlib import nullcontext, redirect_stdout
from io import StringIO
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from check_container import Gate, GateError, SCRATCH, scratch_trial


class ScratchTrialTests(unittest.TestCase):
    def test_restart_rejects_replacement_after_stopped_inspection(self):
        identity = "a" * 64
        replacement = "b" * 64
        name = "fixture-trial"
        size = 8 * 1024 * 1024
        gate = Mock(image_id="verified-image")
        gate.trial.return_value = nullcontext(identity)
        stopped = {"Id": identity, "Image": gate.image_id, "State": {"Status": "exited"}}
        mountinfo = (
            f"700 65532 65532\n4096 2048\n"
            f"31 27 0:27 / {SCRATCH} rw,nosuid,nodev,noexec - tmpfs tmpfs rw,noswap\n"
        ).encode()
        replaced = False
        operations = []

        def inspect(resource, target):
            nonlocal replaced
            self.assertEqual((resource, target), ("container", identity))
            self.assertEqual(operations, [(operation, identity)
                                          for operation in ("start", "exec", "exec", "stop")])
            replaced = True
            return stopped

        def call(resource, operation, *args, **kwargs):
            self.assertEqual(resource, "container")
            target = args[-1] if operation == "stop" else args[0]
            operations.append((operation, target))
            if target == name:
                target = replacement if replaced else identity
            if replaced and target == identity:
                raise GateError("original container no longer exists")
            return SimpleNamespace(stdout=mountinfo)

        gate.docker.inspect.side_effect = inspect
        gate.docker.call.side_effect = call
        output = StringIO()
        with patch("check_container.bound_scratch"), redirect_stdout(output):
            with self.assertRaisesRegex(GateError, "original container no longer exists"):
                scratch_trial(gate, SimpleNamespace(size=size))
        self.assertEqual(operations[-1], ("start", identity))
        self.assertEqual(output.getvalue(), "")


class ContainerCleanupTests(unittest.TestCase):
    def test_cleanup_removes_original_after_name_reuse(self):
        for bound in (False, True):
            with self.subTest(id_recorded_at_creation=bound):
                docker = Mock()
                gate = Gate(docker, None, None, None)
                name = gate.name + "-trial"
                identity = "a" * 64
                replacement = "b" * 64
                observed = {"Id": identity, "Config": {
                    "Labels": {"org.nas-surveillance.gate": gate.name}}}
                gate.containers[name] = None
                if bound:
                    gate.bind_container(name, observed)
                containers = {identity: name}

                def reuse_name():
                    containers[identity] = "renamed-trial"
                    containers[replacement] = name

                def inspect(resource, target):
                    self.assertEqual((resource, target), ("container", name))
                    reuse_name()
                    return observed

                def call(resource, operation, *args, **kwargs):
                    self.assertEqual(resource, "container")
                    if operation == "rm":
                        target = args[-1]
                        self.assertEqual(target, identity)
                        del containers[target]
                        return SimpleNamespace(stdout=b"")
                    self.assertEqual(operation, "ls")
                    selector = args[args.index("--filter") + 1]
                    if selector == f"name=^/{name}$":
                        self.assertFalse(bound)
                        matches = [label for label in containers.values() if label == name]
                    else:
                        self.assertEqual(selector, f"id={identity}")
                        self.assertIn("--no-trunc", args)
                        matches = [identity] if identity in containers else []
                    return SimpleNamespace(stdout="\n".join(matches).encode())

                docker.inspect.side_effect = inspect
                docker.call.side_effect = call
                if bound:
                    reuse_name()
                gate.remove_container(name)
                self.assertEqual(docker.inspect.call_count, 0 if bound else 1)
                self.assertEqual(containers, {replacement: name})
                self.assertEqual(gate.containers, {})
