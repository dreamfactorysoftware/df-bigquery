<?php

namespace DreamFactory\Core\BigQuery\Components;

use DreamFactory\Core\Utility\ScriptingSetting;
use Google\Cloud\BigQuery\BigQueryClient as GoogleClient;
use Illuminate\Support\Arr;
use Illuminate\Support\Facades\Cache;
use Symfony\Component\Cache\Adapter\Psr16Adapter;

class BigQueryClient
{
    /**
     * Client options with plain values. While all scripting is disabled for this instance, other client options
     * (functions, HTTP handlers and request options, key file paths) are not available.
     */
    const PLAIN_OPTIONS = [
        'apiEndpoint',
        'authCacheOptions',
        'location',
        'projectId',
        'quotaProject',
        'requestTimeout',
        'retries',
        'returnInt64AsObject',
        'scopes',
        'suppressKeyFileNotice',
        'universeDomain',
    ];

    /**
     * Credential sources that read a local file or run a program.
     */
    const LOCAL_CREDENTIAL_SOURCES = ['file', 'executable', 'certificate'];

    public static function createForConfig(array $bigQueryConfig): GoogleClient
    {
        static::checkConfigAvailable($bigQueryConfig);
        $options = empty(Arr::get($bigQueryConfig, 'options', [])) ? [] : Arr::get($bigQueryConfig, 'options', []);
        $clientConfig = array_merge([
            'projectId' => $bigQueryConfig['project_id'],
            'keyFile' => json_decode(Arr::get($bigQueryConfig, 'application_credentials_json', null), true),
            'authCache' => self::configureCache($bigQueryConfig['auth_cache_store']),
            'location' => Arr::get($bigQueryConfig, 'location', null),
        ], $options);

        return new GoogleClient($clientConfig);
    }

    /**
     * While all scripting is disabled for this instance, refuses client options other than PLAIN_OPTIONS, and
     * credentials with a credential source that reads a local file or runs a program.
     *
     * @param array $config Service configuration: application_credentials_json and options
     *
     * @throws \DreamFactory\Core\Exceptions\ServiceUnavailableException
     */
    public static function checkConfigAvailable(array $config)
    {
        if (!ScriptingSetting::allDisabled()) {
            return;
        }

        $options = Arr::get($config, 'options');
        foreach (array_keys(is_array($options) ? $options : []) as $key) {
            if (!in_array($key, static::PLAIN_OPTIONS, true)) {
                ScriptingSetting::check("The BigQuery client option $key", 'Remove it from the service options.');
            }
        }

        $credentials = Arr::get($config, 'application_credentials_json');
        $credentials = is_string($credentials) ? json_decode($credentials, true) : $credentials;
        if (is_array($credentials) && static::hasLocalCredentialSource($credentials)) {
            ScriptingSetting::check(
                'A Google credential source that reads a local file or runs a program (credential_source ' .
                implode(', ', static::LOCAL_CREDENTIAL_SOURCES) . ')',
                'Use a service account key or a URL credential source.'
            );
        }
    }

    /**
     * Whether credentials, or credentials nested in them, have a credential source that reads a local file or runs
     * a program.
     *
     * @param array $credentials
     *
     * @return bool
     */
    protected static function hasLocalCredentialSource(array $credentials)
    {
        foreach ($credentials as $key => $value) {
            if (!is_array($value)) {
                continue;
            }
            if ('credential_source' === $key && array_intersect(array_keys($value), static::LOCAL_CREDENTIAL_SOURCES)) {
                return true;
            }
            if (static::hasLocalCredentialSource($value)) {
                return true;
            }
        }

        return false;
    }

    protected static function configureCache($cacheStore)
    {
        $store = Cache::store($cacheStore);

        $cache = new Psr16Adapter($store);

        return $cache;
    }
}