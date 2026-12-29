<?php

namespace Tests\Feature;

use SimpleSoftwareIO\QrCode\Facades\QrCode;
use SimpleSoftwareIO\QrCode\Generator;
use Tests\TestCase;

/** The plain pages, the log viewer and the two QR code routes. */
class PagesAndQrCodesTest extends TestCase
{
    /** The QR generator, swapped for a mock that expects PNG output; images themselves need imagick. */
    private function fakeQrCodes()
    {
        $qr = \Mockery::mock(Generator::class);
        $qr->shouldReceive('format')->once()->with('png')->andReturnSelf();
        QrCode::swap($qr);

        return $qr;
    }

    public function test_welcome_pages_open()
    {
        $this->get('/')->assertOk();
        $this->get('/portal/orders')->assertOk();
    }

    public function test_log_viewer_opens()
    {
        // as on the server, there is a log to show (with none, the viewer hits a PHP deprecation)
        $log = storage_path('logs/laravel.log');
        $made = !is_file($log);
        if ($made) {
            file_put_contents($log, '[' . now()->format('Y-m-d H:i:s') . '] testing.INFO: log viewer test' . PHP_EOL);
        }
        try {
            $this->get('/logs')->assertOk()->assertSee('laravel.log');
        } finally {
            if ($made) {
                @unlink($log);
            }
        }
    }

    public function test_api_user_needs_a_token()
    {
        $this->getJson('/api/user')->assertStatus(401);
    }

    public function test_api_generate_writes_the_kra_invoice_link_as_a_png_named_after_the_text()
    {
        // callers send the invoice number with a trailing dot: the link drops it, the file name keeps it
        $qr = $this->fakeQrCodes();
        $qr->shouldReceive('generate')->once()
            ->with('https://itax.kra.go.ke/KRA-Portal/invoiceChk.htm?actionCode=loadPage&invoiceNo=0050412345678', public_path('0050412345678.png'))
            ->andReturn(null);

        $response = $this->get('/api/generate/0050412345678.')->assertOk()->assertSee('Success');

        // charset names are not case-sensitive: Laravel 9 sent UTF-8, Laravel 11 and later send utf-8
        $this->assertSame('text/plain; charset=utf-8', strtolower($response->headers->get('Content-Type')));
    }

    public function test_web_generate_writes_the_text_as_a_png_named_from_the_request()
    {
        $qr = $this->fakeQrCodes();
        $qr->shouldReceive('generate')->once()->with('any text', public_path('label.png'))->andReturn(null);

        $this->post('/generate', ['text' => 'any text', 'filename' => 'label.'])->assertOk();
    }

    /** The real image needs PHP's imagick extension, as on the server; skipped where it is missing. */
    public function test_api_generate_makes_a_real_png()
    {
        if (!extension_loaded('imagick')) {
            $this->markTestSkipped('imagick is not loaded in this PHP: PNG QR codes need it.');
        }

        $file = public_path('9999999999TEST.png');
        @unlink($file);
        try {
            $this->get('/api/generate/9999999999TEST.')->assertOk();
            $this->assertFileExists($file);
            $this->assertSame("\x89PNG", substr(file_get_contents($file), 0, 4));
        } finally {
            @unlink($file);
        }
    }
}
