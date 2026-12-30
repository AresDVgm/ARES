
import os
from pathlib import Path
import subprocess
import tempfile
import threading
from ares_beta import InviteGate, TenantMonitors, BetaServer, BetaRpc
from test_launch_profile import seed

with tempfile.TemporaryDirectory() as folder:
    root=Path(folder)
    gate=InviteGate(root/'accounts.sqlite','fixture-invite',max_users=3,password_min_length=6)
    tenants=TenantMonitors(root/'tenants',BetaRpc([]),offline=True)
    for name in ('launch_fixture','empty_fixture'):
        token,error=gate.register(name,'fixture-password','fixture-invite')
        assert not error
        if name=='launch_fixture':
            seed(tenants.get(gate.identity(token)['id']).store)
    server=BetaServer(('127.0.0.1',0),gate,tenants,Path(__file__).with_name('web.html'))
    thread=threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    env={**os.environ,'ARES_TEST_ORIGIN':server.origin}
    try:
        subprocess.run([os.environ['ARES_TEST_NODE'],str(Path(__file__).with_name('test_launch_profile_ui.cjs'))],env=env,check=True)
    finally:
        server.shutdown()
        server.server_close()
        tenants.close()
