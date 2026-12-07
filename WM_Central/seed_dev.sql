-- Datos de prueba locales (NO usar en producción; en R2 las WS se dan de alta en WM_Registry)
INSERT OR IGNORE INTO estaciones (idWS, ubicacion, estado, ciudad, alerta_clima, pendiente_parada)
VALUES
  ('WS_01', 'Parque Central - Norte', 'DESCONECTADA', 'Madrid', 0, 0),
  ('WS_02', 'Parque Central - Sur', 'DESCONECTADA', 'Alicante', 0, 0),
  ('WS_03', 'Jardines del Prado', 'DESCONECTADA', 'Oslo', 0, 0);