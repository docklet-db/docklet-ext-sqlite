"""Writes driver.json, the release's entry for Docklet's driver registry.

Usage: driver_entry.py <tag> <owner/repo> <package.tar.gz>...
Each package is named docklet-driver-<id>-<version>-<platform>.tar.gz.
Docklet reads it from releases/latest/download/driver.json and checks the
package it downloads against the sha256 here.
"""
import hashlib
import json
import os
import re
import sys

try:
    import tomllib
except ModuleNotFoundError:
    tomllib = None


def read_cargo_version(path="Cargo.toml"):
    if tomllib is not None:
        with open(path, "rb") as f:
            return tomllib.load(f)["package"]["version"]
    in_package = False
    with open(path, encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if stripped.startswith("["):
                in_package = stripped == "[package]"
                continue
            if in_package:
                m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
                if m:
                    return m.group(1)
    sys.exit(f"could not find [package] version in {path}")


if len(sys.argv) < 3:
    sys.exit("usage: driver_entry.py <tag> <owner/repo> <package.tar.gz>...")

tag, repo, *packages = sys.argv[1:]
if not packages:
    sys.exit("at least one package archive is required")

with open("manifest.json", encoding="utf-8") as f:
    manifest = json.load(f)
if tag != "v" + manifest["version"]:
    sys.exit(f"tag {tag} does not match manifest version {manifest['version']}")
cargo_version = read_cargo_version()
if cargo_version != manifest["version"]:
    sys.exit(f"Cargo.toml version {cargo_version} does not match manifest version {manifest['version']}")

entry = {key: manifest[key] for key in ("id", "kind", "name", "description", "version", "apiVersion")}
entry["packages"] = {}
prefix = f"docklet-driver-{manifest['id']}-{manifest['version']}-"
for path in sorted(packages):
    name = os.path.basename(path)
    if not (name.startswith(prefix) and name.endswith(".tar.gz")):
        sys.exit(f"unexpected package name {name}")
    platform = name[len(prefix):-len(".tar.gz")]
    if platform in entry["packages"]:
        sys.exit(f"duplicate package for platform {platform}")
    with open(path, "rb") as f:
        data = f.read()
    entry["packages"][platform] = {
        "url": f"https://github.com/{repo}/releases/download/{tag}/{name}",
        "sha256": hashlib.sha256(data).hexdigest(),
        "size": len(data),
    }
json.dump(entry, sys.stdout, ensure_ascii=False, indent=2)
print()
