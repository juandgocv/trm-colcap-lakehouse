# Data sources and attribution

This repository contains code and synthetic test fixtures only. **No TRM or COLCAP data is
redistributed in this repository.** Data is retrieved at run time by the user into their own
Databricks workspace.

## TRM (Tasa Representativa del Mercado)

- Publisher: Superintendencia Financiera de Colombia, via the open data portal datos.gov.co.
- Dataset: `32sa-8pi3` (<https://www.datos.gov.co/resource/32sa-8pi3.json>).
- License: Creative Commons Attribution-ShareAlike 4.0 (CC BY-SA 4.0). Attribution: Superintendencia
  Financiera de Colombia. Derived datasets that are shared must keep the same license.
- Fallback: Banco de la República SDMX service, dataflow `BANREP.CIE,DF_TRM,1.0`
  (<https://totoro.banrep.gov.co/sdmx/rest/data/BANREP.CIE,DF_TRM,1.0/all>).

## COLCAP

- Publisher: Banco de la República (SUAMECA, series 2500, "Indice de mercado accionario COLCAP").
  The underlying data originates from the Bolsa de Valores de Colombia (BVC).
- Daily series: obtained by the user as a manual export from the SUAMECA page.
- Monthly series: BanRep SDMX dataflow `BANREP.CIE,DF_COLCAP,1.0`, used only to reconcile the
  daily series.
- Terms: Banco de la República statistics may be reproduced freely with source credit and access
  date. Compilations and adaptations are not covered, and commercial use requires authorization from
  the Bank. For that reason COLCAP data and tables derived from it must not be published from this
  project without checking the current terms.

## Access date

Every landed record carries `_source`, `_source_url`, `_license` and `_extracted_at_utc`, so the
access date and provenance are recorded per extraction in the landing files and in the bronze
tables.

## Suggested citation

> Superintendencia Financiera de Colombia, TRM, datos.gov.co (CC BY-SA 4.0), accessed <date>.
> Banco de la República de Colombia, Índice COLCAP (data originating from Bolsa de Valores de
> Colombia), accessed <date>.
