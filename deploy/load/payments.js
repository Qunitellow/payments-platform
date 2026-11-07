// Нагрузочный тест: платежи через шлюз.
//   k6 run deploy/load/payments.js
//   k6 run -e RATE=100 -e DURATION=2m deploy/load/payments.js
//
// Каждая итерация создаёт платёж (POST /payments) и опрашивает его статус, пока антифрод не примет
// решение. Так меряются две вещи: задержка приёма платежа и сквозное время до решения
// (outbox -> Kafka -> fraud-service -> Kafka -> payment-service).
//
// Токены k6 подписывает сам тем же секретом HS256, что и шлюз, у каждого виртуального пользователя
// свой subject. Лимит шлюза считается на пользователя, поэтому нагрузка не упирается в 429.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:18080';
const JWT_SECRET = __ENV.JWT_SECRET || 'local-dev-secret-change-me-32-bytes-min';
const RATE = Number(__ENV.RATE || 50);
const DURATION = __ENV.DURATION || '60s';
// POLL=0: только создание платежей, без опроса статуса. Так меряется пропускная способность приёма
// без нагрузки от самого опроса (при 200 платежах/с опрос даёт ~2400 GET/с)
const POLL = __ENV.POLL !== '0';
const POLL_INTERVAL_S = 0.2;
const DECISION_TIMEOUT_MS = 15000;

const decisionTime = new Trend('payment_decision_time', true);
const notDecided = new Counter('payment_not_decided');
const rejected = new Counter('payment_rejected');

export const options = {
    scenarios: {
        payments: {
            // Постоянный поток новых платежей в секунду, независимо от того, как быстро отвечает система
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1s',
            duration: DURATION,
            // Итерация длится до решения антифрода, поэтому VU нужно с запасом, иначе k6 пропускает итерации
            preAllocatedVUs: Math.max(20, RATE * 2),
            maxVUs: RATE * 4,
        },
    },
    thresholds: Object.assign({
        http_req_failed: ['rate<0.01'],
        'http_req_duration{name:create}': ['p(95)<500'],
    }, POLL ? {
        payment_decision_time: ['p(95)<3000'],
        payment_not_decided: ['count==0'],
    } : {}),
    summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function base64url(text) {
    return encoding.b64encode(text, 'rawurl');
}

function jwt(subject) {
    const now = Math.floor(Date.now() / 1000);
    const header = base64url(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
    const payload = base64url(JSON.stringify({ iss: 'payments-platform', sub: subject, iat: now, exp: now + 3600 }));
    const signature = crypto.hmac('sha256', JWT_SECRET, `${header}.${payload}`, 'base64rawurl');
    return `${header}.${payload}.${signature}`;
}

// Токен на виртуального пользователя: создаётся один раз при первой итерации VU
let token;

export default function () {
    if (!token) {
        token = jwt(`k6-user-${__VU}`);
    }
    const auth = { Authorization: `Bearer ${token}` };

    // Сквозной номер итерации по всему тесту (__ITER считается отдельно в каждом VU).
    // Новый счёт на каждую итерацию: правило VELOCITY не срабатывает. Платить можно только со своего
    // счёта, поэтому счёт открывается от имени того же пользователя. Каждый 20-й платёж крупный
    // и отклоняется правилом NEW_ACCOUNT_LIMIT
    const n = exec.scenario.iterationInTest;
    const opened = http.post(`${BASE_URL}/accounts`, null, { headers: auth, tags: { name: 'account' } });
    if (!check(opened, { 'счёт открыт (201)': (r) => r.status === 201 })) {
        return;
    }
    const account = opened.json('id');
    const amount = n % 20 === 19 ? 600000 : 100 + (n % 50);
    const started = Date.now();

    const created = http.post(`${BASE_URL}/payments`,
        JSON.stringify({ accountId: account, amount: amount, currency: 'RUB' }),
        {
            headers: { ...auth, 'Content-Type': 'application/json', 'Idempotency-Key': `k6-${exec.scenario.startTime}-${n}` },
            tags: { name: 'create' },
        });
    if (!check(created, { 'платёж создан (201)': (r) => r.status === 201 })) {
        return;
    }
    if (!POLL) {
        return;
    }
    const id = created.json('id');

    while (Date.now() - started < DECISION_TIMEOUT_MS) {
        sleep(POLL_INTERVAL_S);
        const res = http.get(`${BASE_URL}/payments/${id}`, { headers: auth, tags: { name: 'status' } });
        check(res, { 'статус получен (200)': (r) => r.status === 200 });
        const status = res.status === 200 ? res.json('status') : 'PENDING';
        if (status !== 'PENDING') {
            decisionTime.add(Date.now() - started);
            if (status === 'REJECTED') {
                rejected.add(1);
            }
            return;
        }
    }
    notDecided.add(1);
}
