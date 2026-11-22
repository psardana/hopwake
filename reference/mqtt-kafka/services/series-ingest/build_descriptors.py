"""Compiles a directory of .proto files into one descriptor set, at image
build time, and writes a manifest of the sources' hashes.

    python build_descriptors.py PROTOS_DIR OUT.desc OUT.json

Like the Go decoder, a file that does not compile is left out (and listed in
the manifest) so one broken file does not hide the others.
"""

import json
import os
import sys
import tempfile

from google.protobuf import descriptor_pb2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from series_ingest.decode import proto_sums  # noqa: E402


def compile_set(protos, names, out):
    import grpc_tools
    from grpc_tools import protoc

    include = os.path.join(os.path.dirname(grpc_tools.__file__), "_proto")
    args = ["protoc", "-I" + protos, "-I" + include, "--include_imports", "--descriptor_set_out=" + out]
    return protoc.main(args + names) == 0


def main(protos, out_desc, out_manifest):
    sums = proto_sums(protos)
    if not sums:
        sys.exit("no .proto files under %s" % protos)
    names = sorted(sums)
    skipped = {}
    merged = descriptor_pb2.FileDescriptorSet()
    with tempfile.TemporaryDirectory() as tmp:
        whole = os.path.join(tmp, "all.desc")
        if compile_set(protos, names, whole):
            with open(whole, "rb") as f:
                merged.ParseFromString(f.read())
        else:
            # Something failed: compile file by file and keep what works.
            seen = set()
            for i, n in enumerate(names):
                one = os.path.join(tmp, "%d.desc" % i)
                if not compile_set(protos, [n], one):
                    skipped[n] = "does not compile"
                    continue
                part = descriptor_pb2.FileDescriptorSet()
                with open(one, "rb") as f:
                    part.ParseFromString(f.read())
                for fd in part.file:  # dependencies come first
                    if fd.name not in seen:
                        seen.add(fd.name)
                        merged.file.add().CopyFrom(fd)
    if len(skipped) == len(names):
        sys.exit("no .proto file under %s compiled" % protos)
    with open(out_desc, "wb") as f:
        f.write(merged.SerializeToString())
    with open(out_manifest, "w") as f:
        json.dump({"files": sums, "skipped": skipped}, f, indent=1, sort_keys=True)
    print("%d files, %d skipped, %d in the set" % (len(names), len(skipped), len(merged.file)))


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
