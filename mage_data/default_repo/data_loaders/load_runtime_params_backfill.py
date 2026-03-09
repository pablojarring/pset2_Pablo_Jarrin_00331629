if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_data(*args, **kwargs):
    import pandas as pd

    year_start  = int(kwargs.get('year_start',  2022))
    year_end    = int(kwargs.get('year_end',    2025))
    month_start = int(kwargs.get('month_start', 1))
    month_end   = int(kwargs.get('month_end',   12))

    rows = []
    for year in range(year_start, year_end + 1):
        m_lo = month_start if year == year_start else 1
        m_hi = month_end   if year == year_end   else 12
        for month in range(m_lo, m_hi + 1):
            rows.append({
                'year': year,
                'month': month,
                'source_month': f'{year}-{month:02d}',
            })

    print(f'Generated {len(rows)} month(s): '
          f'{rows[0]["source_month"]} → {rows[-1]["source_month"]}')

    return pd.DataFrame(rows)


@test
def test_output(output, *args) -> None:
    assert output is not None, 'Output indefinido'
    assert len(output) > 0, 'No se generaron meses. Revisa las runtime variables.'