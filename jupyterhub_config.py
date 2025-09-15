import sys

# run cull-idle as a service

c.JupyterHub.services = [  # noqa: F821
    {
        "name": "resident-scheduler",
        "admin": True,
        "command": [sys.executable, "resident-scheduler.py", "--timeout=3600"],
    }
]
