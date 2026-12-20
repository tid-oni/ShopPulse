# Export PDF des livrables avec Microsoft Office (Windows) :
# met à jour le sommaire et les champs du rapport, puis exporte chaque .docx / .pptx de livrables/ en PDF.
# Usage : powershell -ExecutionPolicy Bypass -File livrables\build\exporter_pdf.ps1 [fichier ...]
param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Fichiers)

$ErrorActionPreference = "Stop"
$livrables = Split-Path -Parent $PSScriptRoot
if (-not $Fichiers -or $Fichiers.Count -eq 0) {
    $Fichiers = Get-ChildItem $livrables -File | Where-Object { $_.Extension -in ".docx", ".pptx" } | ForEach-Object { $_.FullName }
}

# Word signe chaque enregistrement avec le compte Office ouvert (souvent une adresse email personnelle) :
# on remet les auteurs du document dans cette propriete, sinon l'adresse partirait dans le depot Git.
Add-Type -AssemblyName System.IO.Compression, System.IO.Compression.FileSystem
function Set-DernierAuteur([string]$docx) {
    $zip = [IO.Compression.ZipFile]::Open($docx, "Update")
    try {
        $entree = $zip.GetEntry("docProps/core.xml")
        $lecteur = New-Object IO.StreamReader($entree.Open(), [Text.Encoding]::UTF8); $xml = $lecteur.ReadToEnd(); $lecteur.Close()
        $auteurs = [regex]::Match($xml, "<dc:creator>(.*?)</dc:creator>").Groups[1].Value
        $xml = [regex]::Replace($xml, "<cp:lastModifiedBy>.*?</cp:lastModifiedBy>", "<cp:lastModifiedBy>$auteurs</cp:lastModifiedBy>")
        $entree.Delete()
        $sortie = New-Object IO.StreamWriter($zip.CreateEntry("docProps/core.xml").Open(), (New-Object Text.UTF8Encoding($false)))
        $sortie.Write($xml); $sortie.Close()
    } finally { $zip.Dispose() }
}

$word = $null; $ppt = $null
try {
    foreach ($f in $Fichiers) {
        $f = (Resolve-Path $f).Path
        $pdf = [System.IO.Path]::ChangeExtension($f, ".pdf")
        if ($f.EndsWith(".docx")) {
            if (-not $word) { $word = New-Object -ComObject Word.Application; $word.Visible = $false; $word.DisplayAlerts = 0 }
            $doc = $word.Documents.Open($f, $false, $false)
            foreach ($toc in $doc.TablesOfContents) { $toc.Update() }
            $doc.Fields.Update() | Out-Null
            $doc.Save()
            $doc.ExportAsFixedFormat($pdf, 17)   # 17 = wdExportFormatPDF
            $pages = $doc.ComputeStatistics(2)   # 2 = wdStatisticPages
            $doc.Close($false)
            Set-DernierAuteur $f
            Write-Output "PDF : $pdf ($pages pages)"
        } elseif ($f.EndsWith(".pptx")) {
            if (-not $ppt) { $ppt = New-Object -ComObject PowerPoint.Application }
            $pres = $ppt.Presentations.Open($f, $true, $false, $false)
            $pres.SaveAs($pdf, 32)               # 32 = ppSaveAsPDF
            $n = $pres.Slides.Count
            $pres.Close()
            Write-Output "PDF : $pdf ($n diapositives)"
        }
    }
} finally {
    if ($word) { $word.Quit() | Out-Null; [void][System.Runtime.InteropServices.Marshal]::ReleaseComObject($word) }
    if ($ppt) { $ppt.Quit() | Out-Null; [void][System.Runtime.InteropServices.Marshal]::ReleaseComObject($ppt) }
}
