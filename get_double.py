# попытка вычислить строки дубли из остатков
import re
import sys
from pathlib import Path

import pandas as pd


def load_mol_excel(
    clumns: dict, header_row: list, filename: str, only_selected=True, drop_un=False
) -> pd.DataFrame:
    """считывает xlsx файл с поиском колонок в 2х этажном заголовке таблицы
    возвращает фрейм с найденными колонками
    """

    res = pd.read_excel(filename, dtype=str, header=header_row, engine="calamine")
    res2 = pd.read_excel(filename, nrows=header_row[0], engine="calamine")

    # логическая матрица поиска слова во фрейме
    res3 = res2.apply(lambda col: col.str.contains("Период", na=False), axis=1)
    # удалить пустые строки и колонки, взять первое значение
    res4 = (
        res2[res3]
        .dropna(axis="index", how="all")
        .dropna(axis="columns", how="all")
        .values[0][0]
    )

    # схлопнуть многоэтажный заголовок
    res.columns = ["_".join(a) for a in res.columns.to_flat_index()]  # pyright: ignore[reportAttributeAccessIssue]
    # удалить пустые колонки
    # res = res.dropna(axis="columns", how="all")

    lisc = res.columns.to_list()

    # print(
    #     f"--ОСВ список прочитанных колонок в файле {str(Path(filename).resolve())}: {lisc}, \nколичество колонок: {len(lisc)}"
    # )
    print(
        f"--ОСВ прочитанных колонок в файле {Path(filename).resolve()!s}: {len(lisc)}"
    )
    # список найденных имён колонок
    resl = []
    # дикт для переименования найденных колонок
    renmd = {}

    for li, cl_val in clumns.items():
        dfit = next((x for x in lisc if x.find(li) > -1), "Not found")
        if dfit != "Not found":
            resl.append(dfit)
            # renmd[dfit] = clumns[li]
            renmd[dfit] = cl_val
        else:
            # print(f'Ошибка. Не нашел колонку "{li}" в списке колонок: {lisc} ')
            print(f'\n--ОСВ Ошибка. Не нашел колонку "{li}" в списке колонок')
            sys.exit()

    if only_selected:
        res = res[resl]

    res = res.rename(columns=renmd)

    if drop_un:
        pattern = r"_[A-z:\d{1,2} ]+"
        print(rf"--ОСВ удаление из имени колонок по шаблону '{pattern}'")
        res = res.rename(columns=lambda x: re.sub(pattern, "", x))
        # сбросить дубликаты колонок по именам, сохранив первую
        res = res.loc[:, ~res.columns.duplicated()]

    res["Версия"] = res4
    res["Версия2"] = pd.to_datetime(str(res4).strip()[-10:], format="%d.%m.%Y")

    return res


if __name__ == "__main__":
    mol_file = r"C:\python\pandas-ch\C1_in\1c-ostzr-oper-2026-10.xlsx"
    sapfile = r"C:\python\pandas-ch\SAP_in\stock-2026-10-31{до}.xlsx"

    sap_ost = pd.read_excel(sapfile, engine="calamine")

    res = (
        load_mol_excel(
            {
                "Счет_": "Счет",
                "КСМ_": "КСМ",
                "Код склада SAP_": "Код склада SAP",
                "Партия SAP_": "Партия SAP",
            },
            [9, 10],
            mol_file,
            only_selected=False,
            drop_un=True,
        ),
        mol_file,
    )
    c1_ost = res[0]

    # сбросить строки в которых не заполнен КСМ
    c1_ost = c1_ost.dropna(subset="КСМ")

    # обрезать нули слева
    c1_ost["КСМ"] = c1_ost["КСМ"].str.lstrip("0")

    # обработка пустых кодов склада в 1с
    mask = (c1_ost["Склад / Контрагент / Работник"].isna()) | (
        c1_ost["Склад / Контрагент / Работник"] == "Материалы в пути"
    )
    c1_ost.loc[mask, "Код склада SAP"] = "####"

    # сформировать ключ для слияния
    c1_ost["key"] = (
        c1_ost["Код склада SAP"] + c1_ost["КСМ"].astype("string") + c1_ost["Партия SAP"]
    )
    sap_ost["key"] = (
        sap_ost["Склад"] + sap_ost["Материал"].astype("string") + sap_ost["Партия"]
    )
    sap_ost["Признак_ост"] = "Конечный"

    """
    # 1. Считаем частоту каждого ключа в обоих датафреймах
    counts_1 = c1_ost["key"].value_counts()
    counts_2 = sap_ost["key"].value_counts()

    # 2. Сопоставляем частоты строкам второго датафрейма
    # fillna(0) нужен для ключей, которых вообще нет в df1 (как ключ "D")
    c1_mapped = sap_ost["key"].map(counts_1).fillna(0)
    c2_mapped = sap_ost["key"].map(counts_2)

    # 3. Фильтруем df2
    result = sap_ost[c2_mapped > c1_mapped]
    print(result)

    # result.to_excel("out/doubles.xlsx", engine="xlsxwriter")
    # c1_ost.to_excel("out/c1_ost.xlsx", engine="xlsxwriter")
    """

    # Оставляем строки, где для одного key больше 1 уникального значения в data2
    result = sap_ost[
        sap_ost.groupby("key")["Наименование подразделения"].transform("nunique") > 1
    ]
    result.to_excel("out/doubles2.xlsx", engine="xlsxwriter")

# print(sap_ost)
# print(c1_ost)
