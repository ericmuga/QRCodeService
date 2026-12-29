<?php

namespace Tests\Unit;

use SimpleSoftwareIO\QrCode\Facades\QrCode;
use Tests\TestCase;

/**
 * The QR library itself, run for real on this PHP. The routes make PNGs, which need imagick
 * (see PagesAndQrCodesTest); SVG needs no extension, so the encoding is checked here everywhere.
 */
class QrCodeLibraryTest extends TestCase
{
    public function test_a_kra_invoice_link_renders_as_a_qr_code()
    {
        $svg = (string) QrCode::format('svg')->size(200)
            ->generate('https://itax.kra.go.ke/KRA-Portal/invoiceChk.htm?actionCode=loadPage&invoiceNo=0050412345678');

        $this->assertStringContainsString('<svg', $svg);
        $this->assertStringContainsString('width="200"', $svg);
        $this->assertGreaterThan(1000, strlen($svg));
    }
}
