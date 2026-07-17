from __future__ import annotations

import ast
import struct
import zipfile
from pathlib import Path


MAIN_CLASS = "com.microsoft.fabric.e2e.FabricLivyJarApp"
MAIN_CLASS_ENTRY = MAIN_CLASS.replace(".", "/") + ".class"


def test_python_application_has_valid_syntax(sample_root: Path) -> None:
    source = (
        sample_root / "apps" / "python" / "fabric_livy_python_app.py"
    ).read_text(encoding="utf-8")
    ast.parse(source)


def test_jar_targets_java_11_and_declares_main_class(sample_root: Path) -> None:
    jar_path = sample_root / "dist" / "fabric-livy-e2e.jar"
    assert jar_path.is_file(), f"Missing JAR: {jar_path}"

    with zipfile.ZipFile(jar_path) as archive:
        class_bytes = archive.read(MAIN_CLASS_ENTRY)
        manifest = archive.read("META-INF/MANIFEST.MF").decode("utf-8")

    magic, _minor, major = struct.unpack(">IHH", class_bytes[:8])
    assert magic == 0xCAFEBABE
    assert major == 55
    assert f"Main-Class: {MAIN_CLASS}" in manifest
