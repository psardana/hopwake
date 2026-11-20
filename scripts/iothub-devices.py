"""Registers devices dev-00000 .. dev-<N-1> in an IoT hub, each with a key
derived from a group key the way a DPS group enrollment derives them
(HMAC-SHA256 of the device ID). Used by scripts/cloud-azure.sh and
scripts/azure-live.sh.

  HOST=<hub>.azure-devices.net OWNER_KEY=<iothubowner key> GROUP_KEY=<base64> DEVICES=10 python3 scripts/iothub-devices.py
"""
import base64, hashlib, hmac, json, os, time, urllib.error, urllib.parse, urllib.request

host, n = os.environ["HOST"], int(os.environ["DEVICES"])


def sign(key, msg):
    return base64.b64encode(hmac.new(base64.b64decode(key), msg.encode(), hashlib.sha256).digest()).decode()


sr = urllib.parse.quote(host, safe="")
se = str(int(time.time()) + 3600)
token = "SharedAccessSignature sr=%s&sig=%s&se=%s&skn=iothubowner" % (
    sr, urllib.parse.quote(sign(os.environ["OWNER_KEY"], sr + "\n" + se), safe=""), se)
for i in range(n):
    dev = "dev-%05d" % i
    key = sign(os.environ["GROUP_KEY"], dev)
    body = json.dumps({"deviceId": dev, "authentication": {"type": "sas", "symmetricKey": {"primaryKey": key, "secondaryKey": key}}}).encode()
    req = urllib.request.Request("https://%s/devices/%s?api-version=2021-04-12" % (host, dev), data=body, method="PUT",
                                 headers={"Authorization": token, "Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req).read()
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise SystemExit("%s: %s %s" % (dev, e.code, e.read()[:200]))
print("%d devices" % n)
