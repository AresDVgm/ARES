import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock
from ares_beta import TenantMonitors


class TenantStreamTests(unittest.TestCase):
    def test_roots_and_fair_stream_budget(self):
        with tempfile.TemporaryDirectory() as folder:
            tenants=TenantMonitors(Path(folder),Mock(),offline=True)
            self.addCleanup(tenants.close)
            monitors=[]
            for k in range(5):
                monitor=Mock()
                root=f'root{k}'
                monitor.store.watches.return_value=[{'active':True,'address':root}]
                monitor.stream_wallets.return_value=[root]+[f'{k}:wallet{j}' for j in range(119)]
                monitor.stream_controls.return_value=[]
                monitors.append(monitor)
                tenants.monitors[str(k)]=monitor
            addresses=tenants.stream_addresses()
            self.assertEqual(addresses[:5],tuple(f'root{k}' for k in range(5)))
            self.assertEqual(len(addresses),600)
            for k in range(5):
                self.assertEqual(sum(a.startswith(f'{k}:wallet') for a in addresses[:400]),79)
            self.assertEqual(tenants.routes['2:wallet0'],[monitors[2]])


if __name__=='__main__':unittest.main()
