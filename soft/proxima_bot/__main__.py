import asyncio
import logging
import signal
import sys
import aiohttp
from .api import Telegram
from .config import Config
from .advanced_db import ExtendedStore
from .hub_server import HubHttpServer
from .workspace_app import WorkspaceApp


def _install_shutdown_signals(loop: asyncio.AbstractEventLoop, run_task: asyncio.Task):
    """Cancel the main Soft task cleanly on SIGINT, SIGTERM, or Windows SIGBREAK."""
    def request_stop(_signame: str) -> None:
        if not run_task.done():
            run_task.cancel()

    signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, 'SIGBREAK'):
        signals.append(signal.SIGBREAK)
    loop_handlers: list[signal.Signals] = []
    previous_handlers: list[tuple[signal.Signals, object]] = []
    for sig in signals:
        name = getattr(sig, 'name', str(sig))
        try:
            loop.add_signal_handler(sig, request_stop, name)
            loop_handlers.append(sig)
            continue
        except (NotImplementedError, RuntimeError, ValueError):
            pass
        try:
            prev = signal.getsignal(sig)
            signal.signal(
                sig,
                lambda _num, _frame, s=name: loop.call_soon_threadsafe(request_stop, s),
            )
            previous_handlers.append((sig, prev))
        except (OSError, RuntimeError, ValueError):
            pass

    def restore() -> None:
        for sig in loop_handlers:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                pass
        for sig, prev in previous_handlers:
            try:
                signal.signal(sig, prev)
            except (OSError, RuntimeError, ValueError):
                pass

    return restore


async def main() -> None:
    for stream in (sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, 'reconfigure'):
            stream.reconfigure(errors='replace')
    cfg=Config.from_env()
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(name)s %(message)s')
    db=ExtendedStore(cfg.database_path,timezone_name=cfg.timezone_name)
    db.owner_id=cfg.owner_id
    try:
        async with aiohttp.ClientSession() as session:
            tg=Telegram(session,cfg.telegram_token)
            app=WorkspaceApp(cfg,db,tg,session)
            hub_server = (
                HubHttpServer(
                    app,
                    cfg.hub_internal_token,
                    host=cfg.hub_host,
                    port=cfg.hub_port,
                )
                if cfg.hub_mode else None
            )
            if hub_server is not None:
                await hub_server.start()
            run_task = asyncio.create_task(app.run(), name='proxima_soft_run')
            restore_signals = _install_shutdown_signals(asyncio.get_running_loop(), run_task)
            try:
                await run_task
            except asyncio.CancelledError:
                logging.getLogger('proxima_bot').info('Bot stopped.')
            finally:
                restore_signals()
                if hub_server is not None:
                    await hub_server.stop()
                await app.close()
    finally:
        db.close()


if __name__=='__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.getLogger('proxima_bot').info('Bot stopped.')
