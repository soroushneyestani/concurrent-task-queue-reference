# LinkedIn-Entwurf

Was passiert, wenn mehr Aufgaben eingehen, als die Worker verarbeiten können?

Für Concurrent Task Queue habe ich eine lokale Go-Bibliothek mit fester Worker-Anzahl entwickelt. Ein Aufnahmeslot bleibt reserviert, solange eine Aufgabe wartet, läuft oder auf einen erneuten Versuch wartet. Bei ausgelasteter Queue kann der Aufrufer mit einem Context warten oder eine sofortige Ablehnung erhalten.

Die Demo zeigt Überlast, kooperative Abbrüche und begrenzte Wiederholungen. Deterministische Tests prüfen Zustandsübergänge und Shutdown. Das Benchmark-Werkzeug misst die echte Queue mit synthetischen Lasten und dokumentiert die Grenzen der Messung.

#Golang #Nebenläufigkeit #SoftwareEngineering #Backpressure #Testing
