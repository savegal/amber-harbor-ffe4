"""Add a visible account list to the existing in-memory import providers."""


def with_inventory(call):
    accounts = {}

    async def request(*args, **kwargs):
        method, path = args[-2:]
        if (method, path) == ('GET', '/v1/accounts'):
            params = kwargs['params']
            folder = params.get('folder')
            items = [row for row in accounts.values() if not folder or row.get('folderId') == folder]
            start = params['offset']
            return {'accounts': items[start:start + params['limit']], 'total': len(items)}
        response = await call(*args, **kwargs)
        if path == '/v1/accounts/import':
            item = dict(response.get('account', {}))
            if 'accountId' in item:
                item.setdefault('folderId', kwargs['payload'].get('folderId'))
                accounts[item['accountId']] = item
        return response

    return request
