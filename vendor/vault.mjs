// Adapted from @linxin666/dsh-ssh 0.4.32 (Apache-2.0, see LICENSE).
// Modified: standalone ESM; no Harness runtime, persistent writes, pool or command retries.
import { createDecipheriv } from 'node:crypto';
import { Entry } from '@napi-rs/keyring';
const KEYRING_SERVICE = 'dsh-ssh';
const KEYRING_ACCOUNT = 'master-key-v1';
const KEY_BYTES = 32;
const IV_BYTES = 12;
const TAG_BYTES = 16;
export function isSecretEnvelope(value) {
    if (typeof value !== 'object' || value === null) return false;
    const envelope = value;
    return envelope.version === 1 && envelope.algorithm === 'aes-256-gcm' && typeof envelope.iv === 'string' && typeof envelope.tag === 'string' && typeof envelope.ciphertext === 'string';
}
function systemSecretKeyStore() {
    let entry;
    const open = ()=>{
        entry ??= new Entry(KEYRING_SERVICE, KEYRING_ACCOUNT, process.platform === 'linux' ? {
            linux: {
                store: 'secret-service'
            }
        } : undefined);
        return entry;
    };
    return {
        read: ()=>open().getPassword()
    };
}
export function keyringFailure(action, error, platform = process.platform) {
    const message = error instanceof Error ? error.message : String(error);
    const hint = platform === 'linux' ? '; dsh-ssh needs the Linux Secret Service for stored credentials (host metadata remains readable)' : '';
    return new Error(`system keychain ${action} failed: ${message}${hint}`);
}
export class KeyringSecretVault {
    key;
    constructor(){
        this.store = systemSecretKeyStore();
    }
    decrypt(envelope, context) {
        const iv = Buffer.from(envelope.iv, 'base64');
        const tag = Buffer.from(envelope.tag, 'base64');
        if (iv.length !== IV_BYTES || tag.length !== TAG_BYTES) {
            throw new Error('stored SSH secret envelope is invalid');
        }
        try {
            const decipher = createDecipheriv('aes-256-gcm', this.masterKey(false), iv);
            decipher.setAAD(Buffer.from(context, 'utf8'));
            decipher.setAuthTag(tag);
            return Buffer.concat([
                decipher.update(Buffer.from(envelope.ciphertext, 'base64')),
                decipher.final()
            ]).toString('utf8');
        } catch (error) {
            if (error instanceof Error && error.message.startsWith('system keychain')) throw error;
            throw new Error('stored SSH secret cannot be decrypted; re-enter it or restore the system keychain master key', {
                cause: error
            });
        }
    }
    masterKey(create) {
        if (this.key !== undefined) return this.key;
        let encoded;
        try {
            encoded = this.store.read();
        } catch (error) {
            throw keyringFailure('read', error);
        }
        if (encoded === null) {
            throw new Error('system keychain has no dsh-ssh master key; stored SSH secrets cannot be decrypted');
        }
        const decoded = Buffer.from(encoded, 'base64');
        if (decoded.length !== KEY_BYTES || decoded.toString('base64') !== encoded) {
            throw new Error('system keychain contains an invalid dsh-ssh master key');
        }
        this.key = decoded;
        return decoded;
    }
}
