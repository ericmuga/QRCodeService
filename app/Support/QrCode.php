<?php

namespace App\Support;

use BaconQrCode\Renderer\Color\Rgb;
use BaconQrCode\Renderer\Eye\ModuleEye;
use BaconQrCode\Renderer\Image\ImagickImageBackEnd;
use BaconQrCode\Renderer\Image\SvgImageBackEnd;
use BaconQrCode\Renderer\ImageRenderer;
use BaconQrCode\Renderer\Module\SquareModule;
use BaconQrCode\Renderer\RendererStyle\EyeFill;
use BaconQrCode\Renderer\RendererStyle\Fill;
use BaconQrCode\Renderer\RendererStyle\RendererStyle;
use BaconQrCode\Writer;
use Illuminate\Support\HtmlString;
use InvalidArgumentException;

/**
 * QR codes made with bacon/bacon-qr-code the way simplesoftwareio/simple-qrcode 4.2 made them
 * with its defaults, which is all this app used before that package was abandoned: 100 pixels,
 * no margin, black squares on pure white (Bacon's own default is #fefefe), error correction L,
 * ISO-8859-1 text. The images are the same squares as before; Bacon 3 only starts drawing
 * three corner squares from a different point, so an SVG file is not byte-identical.
 *
 * PNG needs PHP's imagick extension (as before); SVG needs no extension.
 * Each setting returns a copy, so one request's choices never carry over to the next call.
 */
class QrCode
{
    private string $format = 'svg';

    private int $size = 100;

    public function format(string $format): self
    {
        if (!in_array($format, ['svg', 'png'], true)) {
            throw new InvalidArgumentException("The QR code format must be svg or png, not {$format}.");
        }

        $copy = clone $this;
        $copy->format = $format;

        return $copy;
    }

    public function size(int $pixels): self
    {
        $copy = clone $this;
        $copy->size = $pixels;

        return $copy;
    }

    /** The image; when $filename is given it is written there instead and nothing is returned. */
    public function generate(string $text, ?string $filename = null): ?HtmlString
    {
        $backEnd = $this->format === 'png' ? new ImagickImageBackEnd('png') : new SvgImageBackEnd();
        $fill = Fill::withForegroundColor(new Rgb(255, 255, 255), new Rgb(0, 0, 0), EyeFill::inherit(), EyeFill::inherit(), EyeFill::inherit());
        $style = new RendererStyle($this->size, 0, SquareModule::instance(), new ModuleEye(SquareModule::instance()), $fill);
        $image = (new Writer(new ImageRenderer($style, $backEnd)))->writeString($text);

        if ($filename) {
            file_put_contents($filename, $image);

            return null;
        }

        return new HtmlString($image);
    }
}
