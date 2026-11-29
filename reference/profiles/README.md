# Device profiles

A profile says how a kind of device behaves: its role (device, gateway or
child), the channels it is expected to send on and how often. The rules file
lists the profiles it uses and assigns them to devices by ID pattern; see
`docs/rules.md`, "Device kinds".

The reference pipeline needs none: its devices are of the built-in `base`
kind, judged on whatever they are seen on. `HOPWAKE_PROFILES` points the
deployment at another folder of profiles.
