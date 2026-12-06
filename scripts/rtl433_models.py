#!/usr/bin/env python3
"""List the device models rtl_433 can print for pulse data, from its source tree.

KAT feeds rtl_433 pulse data (`-r ook:-`), which reaches only OOK decoders. The models those
can print are the "model" strings of every src/devices/*.c file with an r_device that is
registered in include/rtl_433_devices.h, OOK-modulated and enabled by default. (Such a file can
also hold FSK decoders; their models are listed too, which does no harm.)

Usage:
    python3 -I scripts/rtl433_models.py <rtl_433 source dir> > testdata/rtl433/ook-models-<version>.txt

Exits with an error if a file in that set names its model in a way this script cannot read
(not a string literal), so the list is never silently short.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

R_DEVICE = re.compile(r"r_device\s+(?:const\s+)?(\w+)\s*=\s*\{(.*?)\};", re.S)
MODULATION = re.compile(r"\.modulation\s*=\s*(\w+)")
DISABLED = re.compile(r"\.disabled\s*=\s*[1-9]")
# "model", "", DATA_STRING, <value>,   and   "model", "", DATA_COND, <cond>, DATA_STRING, <value>,
MODEL_VALUE = re.compile(r'"model",\s*"[^"]*",\s*(?:DATA_COND,[^,]+,\s*)?DATA_STRING,\s*([^,]+),')
MODEL_DATA_STR = re.compile(r'data_str\([^,]*,\s*"model"')
LITERAL = re.compile(r'"([^"]+)"')


def ook_files(src: pathlib.Path) -> list[pathlib.Path]:
    registered = set(re.findall(r"^\s*DECL\((\w+)\)", (src / "include/rtl_433_devices.h").read_text(), re.M))
    files = []
    for path in sorted((src / "src/devices").glob("*.c")):
        for name, body in R_DEVICE.findall(path.read_text(errors="replace")):
            modulation = MODULATION.search(body)
            if (name in registered and modulation and modulation.group(1).startswith("OOK_")
                    and not DISABLED.search(body)):
                files.append(path)
                break
    return files


def models(path: pathlib.Path) -> set[str]:
    text = path.read_text(errors="replace")
    if MODEL_DATA_STR.search(text):
        sys.exit(f"{path.name}: sets its model with data_str(); add support for it")
    found = set()
    for value in MODEL_VALUE.findall(text):
        literals = LITERAL.findall(value)
        if not literals:
            sys.exit(f"{path.name}: model {value.strip()!r} is no string literal; add support for it")
        found.update(literals)
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description="List the device models rtl_433 can print for pulse data.")
    parser.add_argument("source", type=pathlib.Path, help="an rtl_433 source tree (release tarball or Git)")
    files = ook_files(parser.parse_args().source)
    names = sorted(set().union(*(models(f) for f in files)))
    print("# The device models rtl_433 can print for pulse data: every \"model\" string in a")
    print("# src/devices/*.c file with a registered OOK decoder that is enabled by default (pulse data")
    print("# reaches no FSK decoder; FSK decoders sharing such a file add a few models that cannot")
    print(f"# appear). Written by scripts/rtl433_models.py from {len(files)} files.")
    for name in names:
        print(name)


if __name__ == "__main__":
    main()
