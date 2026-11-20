# The files the VM's stacks read (compose files, rules, collector and broker
# configuration), shipped through the registry like the images, so the VM
# needs no copy of the repository (ADR 0033). No secrets: those come from the
# Key Vault at each deploy. deploy/azure/files.Dockerfile.dockerignore keeps
# out everything else.
FROM busybox:1.37
COPY . /files
CMD ["true"]
