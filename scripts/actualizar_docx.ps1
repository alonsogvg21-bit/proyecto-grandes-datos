# Abre el reporte en Word (COM), actualiza el índice y los campos (números de página),
# guarda el .docx y exporta un PDF para revisarlo.
#   powershell -ExecutionPolicy Bypass -File scripts\actualizar_docx.ps1
$ErrorActionPreference = "Stop"
$docx = Join-Path $PSScriptRoot "..\reporte\Tercer_avance_del_proyecto_final.docx" | Resolve-Path
$pdf = [System.IO.Path]::ChangeExtension($docx, ".pdf")
$word = New-Object -ComObject Word.Application
$word.Visible = $false
$word.DisplayAlerts = 0
try {
    $doc = $word.Documents.Open($docx.Path, $false, $false)
    $doc.Fields.Update() | Out-Null
    foreach ($toc in $doc.TablesOfContents) { $toc.Update() }
    $doc.Fields.Update() | Out-Null
    $doc.Save()
    $doc.ExportAsFixedFormat($pdf, 17)   # 17 = wdExportFormatPDF
    "paginas: " + $doc.ComputeStatistics(2)
    $doc.Close($false)
} finally {
    $word.Quit()
}
"PDF: $pdf"
