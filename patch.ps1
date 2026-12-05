$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$enc  = New-Object System.Text.UTF8Encoding($false)

$pairs = @(
  @([char]0x00E2 + [char]0x20AC + [char]0x201D), [char]0x2014),
  @([char]0x00E2 + [char]0x20AC + [char]0x00A6), [char]0x2026),
  @([char]0x00E2 + [char]0x20AC + [char]0x201C), [char]0x2014),
  @([char]0x00E2 + [char]0x201A + [char]0x201A), [char]0x2082),
  @([char]0x00C3 + [char]0x2014),                [char]0x00D7),
  @([char]0x00C2 + [char]0x00B7),                [char]0x00B7),
  @([char]0x00C2 + [char]0x00B0),                [char]0x00B0),
  @([char]0x00E2 + [char]0x0152 + [char]0x02DC + [char]0x004B), [char]0x2318 + [char]0x004B),
  @([char]0x00E2 + [char]0x2020 + [char]0x2018), [char]0x2191),
  @([char]0x00E2 + [char]0x2020 + [char]0x201C), [char]0x2193),
  @([char]0x00F0 + [char]0x0178 + [char]0x2019 + [char]0x00BE), [char]0x1F4BE),
  @([char]0x00F0 + [char]0x0178 + [char]0x2014 + [char]0x201E + [char]0x00EF + [char]0x00B8 + [char]0x008F), [char]0x1F5C4 + [char]0xFE0F),
  @([char]0x00F0 + [char]0x0178 + [char]0x2014 + [char]0x0192 + [char]0x00EF + [char]0x00B8 + [char]0x008F), [char]0x1F5C3 + [char]0xFE0F),
  @([char]0x00F0 + [char]0x0178 + [char]0x00A7 + [char]0x00B1), [char]0x1F9F1),
  @([char]0x00F0 + [char]0x0178 + [char]0x0152 + [char]0x20AC), [char]0x1F300),
  @([char]0x00F0 + [char]0x0178 + [char]0x201C + [char]0x00A6), [char]0x1F4E6),
  @([char]0x00E2 + [char]0x02DC + [char]0x0081 + [char]0x00EF + [char]0x00B8 + [char]0x008F), [char]0x2601 + [char]0xFE0F),
  @([char]0x00F0 + [char]0x0178 + [char]0x203A + [char]0x00A1 + [char]0x00EF + [char]0x00B8 + [char]0x008F), [char]0x1F6E1 + [char]0xFE0F)
)

Get-ChildItem -LiteralPath $root -Filter *.html | ForEach-Object {
  $c = [System.Text.Encoding]::UTF8.GetString([System.IO.File]::ReadAllBytes($_.FullName))
  foreach ($p in $pairs) { $c = $c.Replace($p[0], $p[1]) }
  [System.IO.File]::WriteAllText($_.FullName, $c, $enc)
  Write-Host ("fixed: " + $_.Name)
}
Write-Host "done"
