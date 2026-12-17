"""Shared Telegram client with the optional local IPv4 route."""

import os
from ipaddress import IPv4Address
from socket import AF_INET

from aiohttp.resolver import ThreadedResolver
from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession


class TelegramIPv4Resolver(ThreadedResolver):
    def __init__(self, address: str):
        super().__init__()
        self.address = address

    async def resolve(self, host, port=0, family=AF_INET):
        return await super().resolve(self.address if host == "api.telegram.org" else host, port, family)


class TelegramIPv4Session(AiohttpSession):
    def __init__(self, address: str):
        super().__init__()
        self.address = str(IPv4Address(address))

    async def create_session(self):
        if self._session is None or self._session.closed:
            self._connector_init["resolver"] = TelegramIPv4Resolver(self.address)
        return await super().create_session()


def create_telegram_bot(token: str, *, parse_mode: str | None = None) -> Bot:
    address = os.getenv("TELEGRAM_API_IPV4", "").strip()
    session = TelegramIPv4Session(address) if address else None
    return Bot(token=token, session=session, default=DefaultBotProperties(parse_mode=parse_mode))
