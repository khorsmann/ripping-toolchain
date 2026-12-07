# TODO

## GitHub-Updates und Absicherung

- [ ] GitHub Actions für PR-Tests einrichten. Mit `uv sync --locked --dev` installieren und mit `uv run --locked pytest` testen. Externe Actions auf vollständige Commit-SHAs pinnen. Der Test-Workflow erhält Leserechte und keine Zugangsdaten zu den Hosts.
- [ ] `main` schützen und erfolgreiche Tests vor dem Merge verlangen. Änderungen an `uv.lock`, Workflows und Installer vor der Freigabe prüfen.
- [ ] Den Transcode-Worker auf einen eigenen Dienstbenutzer mit den nötigen Rechten für GPU, Medienpfade und SQLite-Queue umstellen.
- [ ] Eine Release-Freigabe mit signierten Tags einrichten. Den öffentlichen Schlüssel lokal auf den Hosts hinterlegen und den privaten Signierschlüssel außerhalb von GitHub Actions verwahren.
- [ ] Danach automatische Host-Updates für `transcode` und `anja-pi` prüfen. Nur verifizierte Releases installieren, bei fehlgeschlagener Prüfung die laufende Version weiterverwenden und den Versionswechsel zwischen Jobs durchführen.

Dependabot bleibt vorerst zurückgestellt. Python-Abhängigkeiten werden bei Bedarf manuell aktualisiert und über `uv.lock` festgeschrieben.
