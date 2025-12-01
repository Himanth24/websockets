export class TokenBucket {
    constructor(capacity = 10, refillTokensPerSec = 1) {
        this.capacity = Math.max(1, capacity);
        this.tokens = this.capacity;
        this.refillPerSec = Math.max(0, refillTokensPerSec);
        this._lastRefill = Date.now(); // ms
    }

    _refillIfNeeded() {
        if (this.refillPerSec <= 0) {
            return;
        }
        const now = Date.now();
        const elapsedMs = now - this._lastRefill;
        if (elapsedMs <= 0) return;
        const tokensToAdd = (elapsedMs / 1000) * this.refillPerSec;
        if (tokensToAdd > 0) {
            this.tokens = Math.min(this.capacity, this.tokens + tokensToAdd);
            this._lastRefill = now;
        }
    }
    consume(count = 1) {
        this._refillIfNeeded();
        if (count <= 0) return { ok: true, remaining: this.tokens };
        if (this.tokens >= count) {
            this.tokens -= count;
            return { ok: true, remaining: this.tokens };
        }
        return { ok: false, remaining: this.tokens };
    }
    timeUntil(count = 1) {
        if (this.refillPerSec <= 0) return Infinity;
        this._refillIfNeeded();
        if (this.tokens >= count) return 0;
        const tokensNeeded = count - this.tokens;
        const seconds = tokensNeeded / this.refillPerSec;
        return Math.ceil(seconds * 1000);
    }
    snapshot() {
        this._refillIfNeeded();
        return { capacity: this.capacity, tokens: this.tokens, refillPerSec: this.refillPerSec };
    }
}
