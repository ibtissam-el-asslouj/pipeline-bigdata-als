# Enregistre l'image du presse-papiers dans docs/captures/ du projet.
# 1) Copiez votre capture (Win + Shift + S ou Ctrl+C)
# 2) Double-cliquez sur ce script (ouverture dans PowerShell)
# 3) Tapez le nom voulu : spark_ui  ou  hdfs_ui
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing

$dest = "$env:USERPROFILE\Downloads\big data\pipeline-bigdata-als-main\docs\captures"
New-Item -ItemType Directory -Force -Path $dest | Out-Null

$name = Read-Host "Nom du fichier (ex: spark_ui ou hdfs_ui)"
if (-not $name) { Write-Host "Nom vide, rien a faire"; Read-Host "Entree pour fermer"; exit }

$img = [System.Windows.Forms.Clipboard]::GetImage()
if ($null -eq $img) {
    Write-Host "AUCUNE image dans le presse-papiers. Recreez la capture (Win+Shift+S) puis relancez." -ForegroundColor Yellow
} else {
    $path = Join-Path $dest "$name.png"
    $img.Save($path, [System.Drawing.Imaging.ImageFormat]::Png)
    Write-Host "Enregistre : $path" -ForegroundColor Green
}
Read-Host "Entree pour fermer"
