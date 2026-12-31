"""Local-only bare Git repository exercising overlapping snapshot publishers."""
import json, pathlib, tempfile, shutil, subprocess, unittest, os
ROOT=pathlib.Path(__file__).resolve().parents[1]

class SnapshotGitTest(unittest.TestCase):
    def test_two_market_writers_and_same_market_conflict(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td); remote=p/"remote.git"
            def cmd(cwd,*args,check=True):
                return subprocess.run(args,cwd=cwd,check=check,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
            cmd(p,"git","init","--bare",str(remote))
            def init(name):
                d=p/name;d.mkdir()
                cmd(d,"git","init","-b","main")
                cmd(d,"git","remote","add","origin",str(remote))
                (d/"etl").mkdir(); (d/"etl"/"repair_stock_dex.py").write_text("# No stock-dex fixture in test\n")
                shutil.copy(ROOT/"etl"/"merge_data_snapshot.py", d/"etl")
                shutil.copy(ROOT/"scripts"/"publish_data_live.sh", d)
                cmd(d,"bash","publish_data_live.sh","restore")
                return d
            def write(d,name,value):
                (d/"site"/"data"/name).write_text(json.dumps(value))
            bootstrap=init("bootstrap")
            write(bootstrap,"manifest.json",{"markets":{"tw":{"v":1},"crypto":{"v":1}}})
            write(bootstrap,"latest_tw.json",{"v":1});write(bootstrap,"latest_crypto.json",{"v":1})
            cmd(bootstrap,"bash","publish_data_live.sh","publish","baseline","tw,crypto")
            a,b,c=init("a"),init("b"),init("c")
            write(a,"manifest.json",{"markets":{"tw":{"v":2},"crypto":{"v":1}}})
            write(a,"latest_tw.json",{"v":2})
            write(b,"manifest.json",{"markets":{"tw":{"v":1},"crypto":{"v":2}}})
            write(b,"latest_crypto.json",{"v":2})
            cmd(a,"bash","publish_data_live.sh","publish","tw","tw")
            cmd(b,"bash","publish_data_live.sh","publish","crypto","crypto")
            result=json.loads(cmd(p,"git","--git-dir",str(remote),"show","data-live:manifest.json").stdout)
            self.assertEqual(result["markets"],{"tw":{"v":2},"crypto":{"v":2}})
            write(c,"manifest.json",{"markets":{"tw":{"v":3},"crypto":{"v":1}}})
            bad=cmd(c,"bash","publish_data_live.sh","publish","conflict","tw",check=False)
            self.assertNotEqual(bad.returncode,0)
            self.assertIn("CONCURRENT_SAME_MARKET",bad.stdout)
            self.assertEqual(json.loads(cmd(p,"git","--git-dir",str(remote),"show","data-live:manifest.json").stdout),result)

if __name__=="__main__": unittest.main()
