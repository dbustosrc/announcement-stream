# Generate original transparent brand assets with the Windows drawing library.
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Drawing
$target = Join-Path $PSScriptRoot '../custom_components/announcement_stream/brand'
[IO.Directory]::CreateDirectory($target) | Out-Null
foreach ($size in @(256, 512)) {
    $bitmap = [Drawing.Bitmap]::new($size, $size)
    $graphics = [Drawing.Graphics]::FromImage($bitmap)
    $graphics.SmoothingMode = [Drawing.Drawing2D.SmoothingMode]::AntiAlias
    $graphics.ScaleTransform($size / 256.0, $size / 256.0)
    $brush = [Drawing.SolidBrush]::new([Drawing.Color]::FromArgb(0, 172, 193))
    $pen = [Drawing.Pen]::new($brush, 16)
    $pen.StartCap = $pen.EndCap = [Drawing.Drawing2D.LineCap]::Round
    $speaker = [Drawing.PointF[]]@(
        [Drawing.PointF]::new(14, 92), [Drawing.PointF]::new(57, 92),
        [Drawing.PointF]::new(114, 40), [Drawing.PointF]::new(114, 216),
        [Drawing.PointF]::new(57, 164), [Drawing.PointF]::new(14, 164)
    )
    $graphics.FillPolygon($brush, $speaker)
    $graphics.DrawArc($pen, 92, 68, 116, 120, -55, 110)
    $graphics.DrawArc($pen, 92, 16, 148, 224, -65, 130)
    $filename = if ($size -eq 256) { 'icon.png' } else { 'icon@2x.png' }
    $bitmap.Save((Join-Path $target $filename), [Drawing.Imaging.ImageFormat]::Png)
    $pen.Dispose()
    $brush.Dispose()
    $graphics.Dispose()
    $bitmap.Dispose()
}
