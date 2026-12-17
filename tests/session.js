// Behaves like a browser behind Vercel: arrives over HTTPS and keeps the session cookie that
// came with a sign-in, sending it back whenever that sign-in's token is used.
const real = globalThis.fetch, jar = new Map();
globalThis.plainFetch = real; // for checks that must send no cookie
globalThis.fetch = async (url, options = {}) => {
    const headers = new Headers(options.headers);
    headers.set('x-forwarded-proto', 'https');
    const cookie = jar.get((headers.get('authorization') || '').slice(7));
    if (cookie && !headers.has('cookie')) headers.set('cookie', cookie);
    const response = await real(url, { ...options, headers });
    const set = response.headers.get('set-cookie');
    if (set && /\/login$/.test(String(url))) {
        const body = await response.clone().json().catch(() => ({}));
        if (body.token) jar.set(body.token, set.split(';')[0]);
    }
    return response;
};
