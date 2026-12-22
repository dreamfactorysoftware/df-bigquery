<?php

namespace DreamFactory\Core\BigQuery\Tests;

use DreamFactory\Core\BigQuery\Components\BigQueryClient;
use DreamFactory\Core\BigQuery\Models\BigQueryConfig;
use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Encryption\Encrypter;
use Illuminate\Support\Facades\Crypt;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\TestCase;

/**
 * BigQuery client options and credentials while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class BigQueryScriptingSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
        $app->instance('encrypter', new Encrypter(random_bytes(32), 'aes-256-cbc'));
        if (!class_exists('Crypt')) {
            class_alias(Crypt::class, 'Crypt');
        }
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected static function serviceAccount()
    {
        return json_encode([
            'type'         => 'service_account',
            'project_id'   => 'sales-project',
            'client_email' => 'reports@sales-project.iam.gserviceaccount.com',
            'private_key'  => "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
            'token_uri'    => 'https://oauth2.googleapis.com/token',
        ]);
    }

    protected static function externalAccount(array $source)
    {
        return json_encode([
            'type'               => 'external_account',
            'audience'           => '//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/q',
            'subject_token_type' => 'urn:ietf:params:oauth:token-type:jwt',
            'token_url'          => 'https://sts.googleapis.com/v1/token',
            'credential_source'  => $source,
        ]);
    }

    protected function model($credentials, $options)
    {
        $model = new BigQueryConfig();
        $model->setAttribute('application_credentials_json', $credentials);
        $model->setAttribute('options', $options);

        return $model;
    }

    protected function assertRefused($credentials, $options, string $message)
    {
        $model = $this->model($credentials, $options);
        try {
            $model->validate($model->getAttributes());
            $this->fail('refused on save');
        } catch (ServiceUnavailableException $ex) {
            $this->assertSame($message, $ex->getMessage());
            $this->assertSame(503, $ex->getStatusCode());
        }
        try {
            BigQueryClient::checkConfigAvailable(['application_credentials_json' => $credentials, 'options' => $options]);
            $this->fail('refused on connect');
        } catch (ServiceUnavailableException $ex) {
            $this->assertSame($message, $ex->getMessage());
        }
    }

    public function testUnchangedWhenSettingIsNotAll()
    {
        foreach ([null, 'php', 'off'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $model = $this->model(static::externalAccount(['file' => '/var/tmp/token']), ['restOptions' => ['timeout' => 5]]);
            $this->assertTrue($model->validate($model->getAttributes()));
        }
    }

    public function testRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach ([
                     [static::serviceAccount(), null],
                     [static::serviceAccount(), ['retries' => 3, 'scopes' => ['https://www.googleapis.com/auth/bigquery'],
                                                 'returnInt64AsObject' => true, 'authCacheOptions' => ['lifetime' => 600]]],
                     [static::externalAccount(['url' => 'https://idp.example.com/token']), ['requestTimeout' => 30]],
                     ['not json', null],
                 ] as [$credentials, $options]) {
            $model = $this->model($credentials, $options);
            $this->assertTrue($model->validate($model->getAttributes()));
            BigQueryClient::checkConfigAvailable(['application_credentials_json' => $credentials, 'options' => $options]);
        }

        foreach (['restOptions', 'httpHandler', 'authHttpHandler', 'restDelayFunction', 'keyFilePath', 'keyFile'] as $option) {
            $this->assertRefused(static::serviceAccount(), ['retries' => 3, $option => 'x'],
                "The BigQuery client option $option is not available while all scripting is disabled for this " .
                'instance. Remove it from the service options.');
        }

        $message = 'A Google credential source that reads a local file or runs a program (credential_source file, ' .
            'executable, certificate) is not available while all scripting is disabled for this instance. ' .
            'Use a service account key or a URL credential source.';
        foreach ([['file' => '/var/tmp/token'], ['executable' => ['command' => '/usr/bin/x']],
                     ['certificate' => ['certificate_config_location' => '/var/tmp/c.json']]] as $source) {
            $this->assertRefused(static::externalAccount($source), null, $message);
        }
        $nested = json_encode([
            'type'               => 'impersonated_service_account',
            'source_credentials' => json_decode(static::externalAccount(['file' => '/var/tmp/token']), true),
        ]);
        $this->assertRefused($nested, null, $message);
    }
}
