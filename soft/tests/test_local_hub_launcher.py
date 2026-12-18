from pathlib import Path
import runpy
from types import SimpleNamespace


def test_existing_local_environment_installs_changed_requirements(monkeypatch,tmp_path):
    launcher=Path(__file__).resolve().parents[2]/'scripts'/'run_local_hub.py'
    module=runpy.run_path(str(launcher))
    resolve=module['_resolve_python']
    python=tmp_path/'.venv'/module['VENV_PYTHON']
    python.parent.mkdir(parents=True)
    python.touch()
    requirements=tmp_path/'requirements.txt'
    requirements.write_text('aiohttp\n',encoding='ascii')
    installs=[]

    def fake_run(args,**kwargs):
        if args[1]=='-c':
            return SimpleNamespace(returncode=0)
        assert args[1:]==['-m','pip','install','-r','requirements.txt']
        installs.append(requirements.read_text(encoding='ascii'))

    monkeypatch.delenv('HUB_TEST_PYTHON',raising=False)
    monkeypatch.setattr(module['subprocess'],'run',fake_run)
    assert resolve('HUB_TEST_PYTHON',python,'Soft',tmp_path)==python.resolve()
    resolve('HUB_TEST_PYTHON',python,'Soft',tmp_path)
    requirements.write_text('aiohttp\naiohttp-socks\n',encoding='ascii')
    resolve('HUB_TEST_PYTHON',python,'Soft',tmp_path)
    assert installs==['aiohttp\n','aiohttp\naiohttp-socks\n']
