#!/usr/bin/env python3
"""Creates a container in a local emulator of Azure Blob Storage (path-style endpoint).

Usage: lru_stall_azure_container.py <endpoint, e.g. http://127.0.0.1:10000/account> <account>
       <base64 account key> <container>
"""
import base64
import email.utils
import hashlib
import hmac
import sys
import urllib.error
import urllib.request

endpoint, account, key, container = sys.argv[1:5]
date = email.utils.formatdate(usegmt=True)
version = "2021-08-06"
headers = f"x-ms-date:{date}\nx-ms-version:{version}\n"
# With a path-style endpoint the account is part of the path, and so appears twice.
resource = f"/{account}/{account}/{container}\nrestype:container"
to_sign = "PUT\n" + "\n" * 11 + headers + resource
signature = base64.b64encode(
    hmac.new(base64.b64decode(key), to_sign.encode(), hashlib.sha256).digest()
).decode()
request = urllib.request.Request(
    f"{endpoint}/{container}?restype=container",
    data=b"",
    method="PUT",
    headers={
        "x-ms-date": date,
        "x-ms-version": version,
        "Authorization": f"SharedKey {account}:{signature}",
    },
)
try:
    with urllib.request.urlopen(request, timeout=20) as response:
        print("container created:", response.status)
except urllib.error.HTTPError as e:
    print("container creation failed:", e.code, e.read()[:300])
    sys.exit(0 if e.code == 409 else 1)
