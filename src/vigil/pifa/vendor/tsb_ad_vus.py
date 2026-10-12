# Vendored from TSB-AD (https://github.com/TheDatumOrg/TSB-AD) at commit
# ed74348e7876c9268b7a737c77f2f5f56f7fa458, licensed under the Apache License 2.0; the licence
# text is in TSB_AD_LICENSE beside this file.
#
# What was taken: from TSB_AD/evaluation/basic_metrics.py, `generate_curve` (the 'opt' branch)
# and the four `basic_metricor` methods it uses -- `range_convers_new`, `new_sequence`,
# `sequencing`, `RangeAUC_volume_opt` -- copied unchanged into a class of the same name; from
# TSB_AD/utils/slidingWindows.py, `find_length_rank`.
#
# What was changed, and only this (ADR-072):
#   * `find_length_rank` calls `_acf` and `_local_maxima` below instead of
#     statsmodels.tsa.stattools.acf(fft=True) and scipy.signal.argrelextrema(x, np.greater),
#     so the metrics run without statsmodels. Both substitutes were checked to return the
#     original's period on every TSB-AD-U series (experiments/pifa/check_vendored_vus.py).
#   * the commented-out plotting lines and the unused 'opt_mem' branch were dropped.
#   * formatting only (line wrapping) where the repository's linter required it.
#
# The adapter `vus_pr` at the end is ours.
# ruff: noqa: N802, N803, N806, E741, E501, SIM102, SIM108, B007

import numpy as np


def generate_curve(label, score, slidingWindow, version="opt", thre=250):
    tpr_3d, fpr_3d, prec_3d, window_3d, avg_auc_3d, avg_ap_3d = (
        basic_metricor().RangeAUC_volume_opt(
            labels_original=label, score=score, windowSize=slidingWindow, thre=thre
        )
    )

    X = np.array(tpr_3d).reshape(1, -1).ravel()
    X_ap = np.array(tpr_3d)[:, :-1].reshape(1, -1).ravel()
    Y = np.array(fpr_3d).reshape(1, -1).ravel()
    W = np.array(prec_3d).reshape(1, -1).ravel()
    Z = np.repeat(window_3d, len(tpr_3d[0]))
    Z_ap = np.repeat(window_3d, len(tpr_3d[0]) - 1)

    return Y, Z, X, X_ap, W, Z_ap, avg_auc_3d, avg_ap_3d


class basic_metricor:
    def __init__(self, a=1, probability=True, bias="flat"):
        self.a = a
        self.probability = probability
        self.bias = bias
        self.eps = 1e-15

    def range_convers_new(self, label):
        """
        input: arrays of binary values
        output: list of ordered pair [[a0,b0], [a1,b1]... ] of the inputs
        """
        anomaly_starts = np.where(np.diff(label) == 1)[0] + 1
        (anomaly_ends,) = np.where(np.diff(label) == -1)
        if len(anomaly_ends):
            if not len(anomaly_starts) or anomaly_ends[0] < anomaly_starts[0]:
                # we started with an anomaly, so the start of the first anomaly is the start of the labels
                anomaly_starts = np.concatenate([[0], anomaly_starts])
        if len(anomaly_starts):
            if not len(anomaly_ends) or anomaly_ends[-1] < anomaly_starts[-1]:
                # we ended on an anomaly, so the end of the last anomaly is the end of the labels
                anomaly_ends = np.concatenate([anomaly_ends, [len(label) - 1]])
        return list(zip(anomaly_starts, anomaly_ends, strict=False))

    def new_sequence(self, label, sequence_original, window):
        a = max(sequence_original[0][0] - window // 2, 0)
        sequence_new = []
        for i in range(len(sequence_original) - 1):
            if sequence_original[i][1] + window // 2 < sequence_original[i + 1][0] - window // 2:
                sequence_new.append((a, sequence_original[i][1] + window // 2))
                a = sequence_original[i + 1][0] - window // 2
        sequence_new.append(
            (
                a,
                min(
                    sequence_original[len(sequence_original) - 1][1] + window // 2,
                    len(label) - 1,
                ),
            )
        )
        return sequence_new

    def sequencing(self, x, L, window=5):
        label = x.copy().astype(float)
        length = len(label)

        for k in range(len(L)):
            s = L[k][0]
            e = L[k][1]

            x1 = np.arange(e + 1, min(e + window // 2 + 1, length))
            label[x1] += np.sqrt(1 - (x1 - e) / (window))

            x2 = np.arange(max(s - window // 2, 0), s)
            label[x2] += np.sqrt(1 - (s - x2) / (window))

        label = np.minimum(np.ones(length), label)
        return label

    # TPR_FPR_window
    def RangeAUC_volume_opt(self, labels_original, score, windowSize, thre=250):
        window_3d = np.arange(0, windowSize + 1, 1)
        P = np.sum(labels_original)
        seq = self.range_convers_new(labels_original)
        l = self.new_sequence(labels_original, seq, windowSize)

        score_sorted = -np.sort(-score)

        tpr_3d = np.zeros((windowSize + 1, thre + 2))
        fpr_3d = np.zeros((windowSize + 1, thre + 2))
        prec_3d = np.zeros((windowSize + 1, thre + 1))

        auc_3d = np.zeros(windowSize + 1)
        ap_3d = np.zeros(windowSize + 1)

        tp = np.zeros(thre)
        N_pred = np.zeros(thre)

        for k, i in enumerate(np.linspace(0, len(score) - 1, thre).astype(int)):
            threshold = score_sorted[i]
            pred = score >= threshold
            N_pred[k] = np.sum(pred)

        for window in window_3d:
            labels_extended = self.sequencing(labels_original, seq, window)
            L = self.new_sequence(labels_extended, seq, window)

            TF_list = np.zeros((thre + 2, 2))
            Precision_list = np.ones(thre + 1)
            j = 0

            for i in np.linspace(0, len(score) - 1, thre).astype(int):
                threshold = score_sorted[i]
                pred = score >= threshold
                labels = labels_extended.copy()
                existence = 0

                for seg in L:
                    labels[seg[0] : seg[1] + 1] = (
                        labels_extended[seg[0] : seg[1] + 1] * pred[seg[0] : seg[1] + 1]
                    )
                    if (pred[seg[0] : (seg[1] + 1)] > 0).any():
                        existence += 1
                for seg in seq:
                    labels[seg[0] : seg[1] + 1] = 1

                TP = 0
                N_labels = 0
                for seg in l:
                    TP += np.dot(labels[seg[0] : seg[1] + 1], pred[seg[0] : seg[1] + 1])
                    N_labels += np.sum(labels[seg[0] : seg[1] + 1])

                TP += tp[j]
                FP = N_pred[j] - TP

                existence_ratio = existence / len(L)

                P_new = (P + N_labels) / 2
                recall = min(TP / P_new, 1)

                TPR = recall * existence_ratio
                N_new = len(labels) - P_new
                FPR = FP / N_new

                Precision = TP / N_pred[j]

                j += 1
                TF_list[j] = [TPR, FPR]
                Precision_list[j] = Precision

            TF_list[j + 1] = [1, 1]  # otherwise, range-AUC will stop earlier than (1,1)

            tpr_3d[window] = TF_list[:, 0]
            fpr_3d[window] = TF_list[:, 1]
            prec_3d[window] = Precision_list

            width = TF_list[1:, 1] - TF_list[:-1, 1]
            height = (TF_list[1:, 0] + TF_list[:-1, 0]) / 2
            AUC_range = np.dot(width, height)
            auc_3d[window] = AUC_range

            width_PR = TF_list[1:-1, 0] - TF_list[:-2, 0]
            height_PR = Precision_list[1:]

            AP_range = np.dot(width_PR, height_PR)
            ap_3d[window] = AP_range

        return (
            tpr_3d,
            fpr_3d,
            prec_3d,
            window_3d,
            sum(auc_3d) / len(window_3d),
            sum(ap_3d) / len(window_3d),
        )


def _acf(x, nlags):
    """statsmodels.tsa.stattools.acf(x, nlags=nlags, fft=True): the biased autocorrelation,
    demeaned, via FFT."""
    x = np.asarray(x, dtype=float)
    n = len(x)
    xo = x - x.mean()
    size = int(2 ** np.ceil(np.log2(2 * n - 1)))
    f = np.fft.fft(xo, size)
    acov = np.fft.ifft(f * np.conjugate(f)).real[:n] / n
    return acov[: nlags + 1] / acov[0]


def _local_maxima(x):
    """scipy.signal.argrelextrema(x, np.greater)[0] with its default order of 1."""
    x = np.asarray(x)
    return np.flatnonzero((x[1:-1] > x[:-2]) & (x[1:-1] > x[2:])) + 1


# determine sliding window (period) based on ACF
def find_length_rank(data, rank=1):
    data = data.squeeze()
    if len(data.shape) > 1:
        return 0
    if rank == 0:
        return 1
    data = data[: min(20000, len(data))]

    base = 3
    auto_corr = _acf(data, nlags=400)[base:]

    local_max = _local_maxima(auto_corr)

    try:
        sorted_local_max = np.argsort([auto_corr[lcm] for lcm in local_max])[::-1]
        max_local_max = sorted_local_max[0]  # Default
        if rank == 1:
            max_local_max = sorted_local_max[0]
        if rank == 2:
            for i in sorted_local_max[1:]:
                if i > sorted_local_max[0]:
                    max_local_max = i
                    break
        if rank == 3:
            for i in sorted_local_max[1:]:
                if i > sorted_local_max[0]:
                    id_tmp = i
                    break
            for i in sorted_local_max[id_tmp:]:
                if i > sorted_local_max[id_tmp]:
                    max_local_max = i
                    break

        final_period = local_max[max_local_max] + base
        if final_period > 300:
            return 125
        return final_period
    except Exception:
        return 125


def vus_pr(labels, score, sliding_window, thre=250):
    """VUS-PR exactly as TSB-AD's `get_metrics` computes it: generate_curve(...)[-1]."""
    labels = np.asarray(labels).astype(int)
    score = np.asarray(score, dtype=float)
    return float(generate_curve(labels, score, int(sliding_window), "opt", thre)[-1])
