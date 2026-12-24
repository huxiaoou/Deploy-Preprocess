import numpy as np
import pandas as pd
from transmatrix import SignalMatrix  # type:ignore
from transmatrix.strategy import SignalStrategy  # type:ignore
from transmatrix.data_api import create_factor_table  # type:ignore
from qtools_sxzq.qdata import CDataDescriptor
from qtools_sxzq.qwidgets import SFY
from typedef import CCfgCss
from solutions.misc import weighted_volatility, decompose_variance, cal_corr_abs_aver


class CCrossSectionStats(SignalStrategy):
    def __init__(
        self,
        cfg_css: CCfgCss,
        data_desc_pv: CDataDescriptor,
        data_desc_avlb: CDataDescriptor,
        universe_sector: dict[str, str],
    ):
        self.cfg_css: CCfgCss
        self.data_desc_pv: CDataDescriptor
        self.data_desc_avlb: CDataDescriptor
        self.universe_sector: dict[str, str]
        super().__init__(cfg_css, data_desc_pv, data_desc_avlb, universe_sector)
        self.css: list[dict] = []

    def init(self):
        self.add_clock(milestones="15:00:00")
        self.subscribe_data("pv", self.data_desc_pv.to_args())
        self.subscribe_data("avlb", self.data_desc_avlb.to_args())
        self.create_factor_table(["val"])

    def on_clock(self):
        avlb = self.avlb.get_window_df("avlb", self.cfg_css.vma_win)[self.data_desc_avlb.codes]
        turnover = self.pv.get_window_df("turnover_major", self.cfg_css.vma_win)[self.data_desc_avlb.codes]
        ret = self.pv.get_window_df("pre_cls_ret_major", self.cfg_css.vma_win)[self.data_desc_avlb.codes]
        ret2: pd.DataFrame = self.pv.get_window_df("pre_cls_ret_major", self.cfg_css.corr_win)[
            self.data_desc_avlb.codes]
        size_avlb, size_turnover, size_ret, size_ret2 = len(avlb), len(turnover), len(ret), len(ret2)
        if any(
            [
                size_avlb < self.cfg_css.vma_win,
                size_turnover < self.cfg_css.vma_win,
                size_ret < self.cfg_css.vma_win,
            ]
        ):
            print(f"[{SFY('WRN')}] {self.time} size of avlb, turnover, ret does not match {SFY(self.cfg_css.vma_win)}")
            print(f"---{SFY('avlb')}---")
            print(avlb)
            print(f"---{SFY('turnover')}---")
            print(turnover)
            print(f"---{SFY('ret')}---")
            print(ret)
        x, wgt = ret[avlb > 0], turnover[avlb > 0]
        volatility = weighted_volatility(x=x, wgt=wgt)
        vma = np.mean(volatility)
        tot_wgt = self.cfg_css.vma_wgt if vma >= self.cfg_css.vma_threshold else 1.0
        daily_data = (
            pd.DataFrame(
                {
                    "avlb": self.avlb.get_dict("avlb"),
                    "return": self.pv.get_dict("pre_cls_ret_major"),
                    "turnover": self.pv.get_dict("turnover_major"),
                }
            )
            .query("avlb > 0")
            .fillna(0)
        )
        daily_data["sector"] = daily_data.index.map(lambda z: self.universe_sector[z])
        w = daily_data["turnover"] ** 0.5
        daily_data["weight"] = w / w.sum()
        daily_data["return"] = daily_data["return"] * 100
        var_tot, var_within, var_between = decompose_variance(df=daily_data[["return", "weight", "sector"]])
        corr_abs_aver = 0.0
        if size_ret2 >= self.cfg_css.corr_win:
            corr: pd.DataFrame = ret2[daily_data.index].astype(np.float64).corr().fillna(0)  # type:ignore
            corr_abs_aver = cal_corr_abs_aver(corr)
        s = pd.Series(
            {
                "VOL": volatility.iloc[-1],
                "VMA": vma,
                "TOTWGT": tot_wgt,
                "VAR_TOT": var_tot,
                "VAR_WITHIN": var_within,
                "VAR_BETWEEN": var_between,
                "VAR_WITHIN_RATIO": var_within / var_tot,
                "CORR_ABS_AVER": corr_abs_aver
            }
        )[self.codes]
        self.update_factor("val", s)


def main_process_css(
    span: tuple[str, str],
    cfg_css: CCfgCss,
    data_desc_pv: CDataDescriptor,
    data_desc_avlb: CDataDescriptor,
    data_desc_css: CDataDescriptor,
    universe_sector: dict[str, str],
):
    cfg = {
        "span": span,
        "codes": data_desc_css.codes,
        "cache_data": False,
        "progress_bar": True,
    }

    # --- run
    mat = SignalMatrix(cfg)
    css = CCrossSectionStats(
        cfg_css=cfg_css,
        data_desc_pv=data_desc_pv,
        data_desc_avlb=data_desc_avlb,
        universe_sector=universe_sector,
    )
    css.set_name("css")
    mat.add_component(css)
    mat.init()
    mat.run()

    # --- save
    dst_path = f"{data_desc_css.db_name}.{data_desc_css.table_name}"
    create_factor_table(dst_path)
    css.save_factors(dst_path)
    return 0
