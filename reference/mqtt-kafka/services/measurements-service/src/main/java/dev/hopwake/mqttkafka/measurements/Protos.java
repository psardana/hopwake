package dev.hopwake.mqttkafka.measurements;

import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Empty;
import com.google.protobuf.FieldMask;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.TypeRegistry;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The message types of a descriptor set (protoc --include_imports --descriptor_set_out), without
 * generated classes, so any type in the protos works. Decoded messages come out as JSON with the
 * field names as in the .proto, numbers written the way the Go stand-in writes them.
 */
public final class Protos {
    private static final Logger log = LoggerFactory.getLogger(Protos.class);

    // Well-known types: use the runtime's own, so JSON prints them in their special forms.
    private static final Map<String, FileDescriptor> WELL_KNOWN = Map.of(
            "google/protobuf/timestamp.proto", Timestamp.getDescriptor().getFile(),
            "google/protobuf/duration.proto", Duration.getDescriptor().getFile(),
            "google/protobuf/any.proto", Any.getDescriptor().getFile(),
            "google/protobuf/struct.proto", Struct.getDescriptor().getFile(),
            "google/protobuf/wrappers.proto", DoubleValue.getDescriptor().getFile(),
            "google/protobuf/empty.proto", Empty.getDescriptor().getFile(),
            "google/protobuf/field_mask.proto", FieldMask.getDescriptor().getFile());

    private final Map<String, Descriptor> types = new TreeMap<>();
    private final Map<String, String> skipped = new TreeMap<>();
    private final JsonFormat.Printer printer;
    private final JsonFormat.Parser parser;

    /** Thrown for a message type no file in the set defines. */
    public static final class UnknownTypeException extends Exception {
        UnknownTypeException(String type) {
            super("unknown message type " + type);
        }
    }

    private Protos(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> protos = new LinkedHashMap<>();
        for (FileDescriptorProto f : set.getFileList()) {
            protos.putIfAbsent(f.getName(), f);
        }
        Map<String, FileDescriptor> built = new LinkedHashMap<>();
        for (String name : protos.keySet()) {
            build(name, protos, built, new HashSet<>());
        }
        TypeRegistry.Builder registry = TypeRegistry.newBuilder();
        for (FileDescriptor f : built.values()) {
            for (Descriptor d : f.getMessageTypes()) {
                add(d);
                registry.add(d);
            }
        }
        TypeRegistry reg = registry.build();
        this.printer = JsonFormat.printer().preservingProtoFieldNames().omittingInsignificantWhitespace().usingTypeRegistry(reg);
        this.parser = JsonFormat.parser().usingTypeRegistry(reg);
    }

    /** Loads a descriptor set file. Files that do not build are left out and logged. */
    public static Protos load(Path path) throws IOException {
        if (Files.isDirectory(path)) {
            throw new IOException(path + " is a directory; want a descriptor set (protoc --include_imports --descriptor_set_out)");
        }
        Protos p = new Protos(FileDescriptorSet.parseFrom(Files.readAllBytes(path)));
        if (p.types.isEmpty()) {
            throw new IOException("no message types in " + path);
        }
        p.skipped.forEach((f, why) -> log.info("protos: skipped {}: {}", f, why));
        return p;
    }

    private FileDescriptor build(String name, Map<String, FileDescriptorProto> protos, Map<String, FileDescriptor> built, Set<String> visiting) {
        if (WELL_KNOWN.containsKey(name)) {
            return WELL_KNOWN.get(name);
        }
        if (built.containsKey(name) || skipped.containsKey(name)) {
            return built.get(name);
        }
        FileDescriptorProto proto = protos.get(name);
        if (proto == null) {
            skipped.put(name, "not in the descriptor set");
            return null;
        }
        if (!visiting.add(name)) {
            skipped.put(name, "import cycle");
            return null;
        }
        List<FileDescriptor> deps = new ArrayList<>();
        for (String dep : proto.getDependencyList()) {
            FileDescriptor d = build(dep, protos, built, visiting);
            if (d == null) {
                skipped.put(name, "needs " + dep);
                return null;
            }
            deps.add(d);
        }
        try {
            FileDescriptor f = FileDescriptor.buildFrom(proto, deps.toArray(new FileDescriptor[0]));
            built.put(name, f);
            return f;
        } catch (DescriptorValidationException e) {
            skipped.put(name, e.getMessage());
            return null;
        }
    }

    private void add(Descriptor d) {
        types.putIfAbsent(d.getFullName(), d);
        d.getNestedTypes().forEach(this::add);
    }

    /** The full names of every message type, sorted. */
    public Set<String> types() {
        return types.keySet();
    }

    public Descriptor descriptor(String type) throws UnknownTypeException {
        Descriptor d = types.get(type);
        if (d == null) {
            throw new UnknownTypeException(type);
        }
        return d;
    }

    /** Decodes a payload as the named type. Missing proto2 required fields fail, as in Go. */
    public DynamicMessage decode(String type, byte[] payload) throws UnknownTypeException, InvalidProtocolBufferException {
        return DynamicMessage.parseFrom(descriptor(type), payload == null ? new byte[0] : payload);
    }

    /** The message as JSON: field names as in the .proto, numbers as the Go stand-in writes them. */
    public String toJson(DynamicMessage m) throws InvalidProtocolBufferException {
        return GoJson.normalize(printer.print(m));
    }

    /** Builds the named message from JSON and serialises it. Required fields may be missing. */
    public byte[] encode(String type, String json) throws UnknownTypeException, InvalidProtocolBufferException {
        DynamicMessage.Builder b = DynamicMessage.newBuilder(descriptor(type));
        parser.merge(json, b);
        return b.buildPartial().toByteArray();
    }
}
