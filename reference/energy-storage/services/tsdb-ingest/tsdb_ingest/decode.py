"""Decodes Protobuf payloads with a descriptor set compiled at image build
time, into the JSON the Go decoder gives (field names as in the .proto)."""

import hashlib
import json
import os

from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory

from .gofmt import to_json


class DecodeError(Exception):
    pass


class UnknownType(DecodeError):
    pass


def proto_sums(directory):
    """SHA-256 of every .proto file under directory, by slash-separated path."""
    sums = {}
    for root, _, files in os.walk(directory):
        for name in files:
            if name.endswith(".proto"):
                path = os.path.join(root, name)
                with open(path, "rb") as f:
                    rel = os.path.relpath(path, directory).replace(os.sep, "/")
                    sums[rel] = hashlib.sha256(f.read()).hexdigest()
    return sums


def load_manifest(path):
    with open(path) as f:
        return json.load(f)


def compare(manifest, directory):
    """How the .proto files under directory differ from those the descriptor
    set was built from: (changed, added, removed)."""
    built, now = manifest.get("files", {}), proto_sums(directory)
    changed = sorted(n for n in now if n in built and now[n] != built[n])
    added = sorted(n for n in now if n not in built)
    removed = sorted(n for n in built if n not in now)
    return changed, added, removed


class Decoder:
    """Holds the message types of a descriptor set. With own_files, only the
    messages of those files can be decoded, not of their standard imports."""

    def __init__(self, descriptor_set, own_files=None):
        with open(descriptor_set, "rb") as f:
            fds = descriptor_pb2.FileDescriptorSet.FromString(f.read())
        self.pool = descriptor_pool.DescriptorPool()
        for fd in fds.file:
            self.pool.AddSerializedFile(fd.SerializeToString())
        self._types = {}
        self._classes = {}
        for fd in fds.file:
            if own_files is not None and fd.name not in own_files:
                continue
            for md in self.pool.FindFileByName(fd.name).message_types_by_name.values():
                self._add(md)

    def _add(self, md):
        self._types[md.full_name] = md
        for nested in md.nested_types:
            self._add(nested)

    def types(self):
        return sorted(self._types)

    def message_class(self, type_name):
        cls = self._classes.get(type_name)
        if cls is None:
            md = self._types.get(type_name)
            if md is None:
                raise UnknownType("unknown message type %s" % type_name)
            cls = self._classes[type_name] = message_factory.GetMessageClass(md)
        return cls

    def decode(self, type_name, payload):
        """Returns (doc, text): the message as a dict and as JSON text."""
        msg = self.message_class(type_name)()
        name = msg.DESCRIPTOR.name
        try:
            msg.ParseFromString(payload)
        except Exception:
            raise DecodeError("decode %s: not a valid %s message" % (name, name))
        if not msg.IsInitialized():
            missing = msg.FindInitializationErrors()
            raise DecodeError("decode %s: required field %s not set" % (name, missing[0].rsplit(".", 1)[-1]))
        try:
            doc = json_format.MessageToDict(msg, preserving_proto_field_name=True, descriptor_pool=self.pool)
            text = to_json(doc)
            text.encode("utf-8")  # strings that are not valid UTF-8 fail here, as in protojson
        except Exception as e:
            raise DecodeError("decode %s: %s" % (name, e))
        return doc, text
