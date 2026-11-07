# -*- coding: utf-8 -*-
"""Génère les figures (données réelles des runs) pour le PDF."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, "docs", "captures")

# Donnees recelles issue des runs ALS (als_grille_rmse, als_metriques)
configs = ["rank=8\nreg=0.05", "rank=8\nreg=0.2", "rank=16\nreg=0.05", "rank=16\nreg=0.2"]
rmse_test = [1.269, 1.032, 1.287, 1.033]
rmse_train = [0.386, 0.582, 0.264, 0.560]
mae_test = [0.972, 0.824, 1.017, 0.830]
baseline = 1.131
baseline_mae = 0.910
best_idx = 1

fig, ax = plt.subplots(1, 2, figsize=(9.6, 3.8))
x = range(len(configs))
ax[0].bar([i - 0.2 for i in x], rmse_train, 0.4, label="RMSE train", color="#7fb3d5")
b2 = ax[0].bar([i + 0.2 for i in x], rmse_test, 0.4, label="RMSE test", color="#1f618d")
ax[0].axhline(baseline, color="#c0392b", linestyle="--", lw=1.5,
              label=f"Baseline RMSE test = {baseline}")
ax[0].set_xticks(list(x)); ax[0].set_xticklabels(configs)
ax[0].set_title("RMSE"); ax[0].legend(fontsize=7, loc="lower left")
for rect, v in zip(b2, rmse_test):
    ax[0].text(rect.get_x() + rect.get_width() / 2, v + 0.015, f"{v:.3f}",
               ha="center", fontsize=8, color="#1f618d")

ax[1].bar([i - 0.2 for i in x], rmse_train, 0.4, label="", color="#7fb3d5")
b4 = ax[1].bar([i + 0.2 for i in x], mae_test, 0.4, label="", color="#1f618d")
ax[1].axhline(baseline_mae, color="#c0392b", linestyle="--", lw=1.5,
              label=f"Baseline MAE test = {baseline_mae}")
ax[1].set_xticks(list(x)); ax[1].set_xticklabels(configs)
ax[1].set_title("MAE")
for rect, v in zip(b4, mae_test):
    ax[1].text(rect.get_x() + rect.get_width() / 2, v + 0.015, f"{v:.3f}",
               ha="center", fontsize=8, color="#1f618d")
ax[1].legend(fontsize=7, loc="lower left")
fig.suptitle("ALS MovieLens (20 000 notes) : train vs test, regularisation regParam=0.2 retenue", fontsize=10)
fig.tight_layout(); fig.savefig(os.path.join(OUT, "als_rmse_grid.png"), dpi=150); plt.close(fig)

temps = [("01\ndédoublonnage", 20000, "notes"),
         ("02\ndécoupage", "19 834 / 166", "train / test"),
         ("03\nbaseline", 1.131, "RMSE test"),
         ("04\nALS tuned", 1.032, "RMSE test"),
         ("05\nmodèle", "/models/als", "versionné")]
fig, ax = plt.subplots(figsize=(7.2, 3.2))
ax.axis("off")
y = 0.5
for i, (etape, valeur, unite) in enumerate(temps):
    color = "#1f618d" if etape.startswith("04") else "#7fb3d5"
    ax.add_patch(plt.Rectangle((i * 1.1 + 0.05, 0.45), 0.9, 0.45, color=color, alpha=0.85))
    ax.text(i * 1.1 + 0.5, 0.67, etape, ha="center", fontsize=9, color="white", weight="bold")
    ax.text(i * 1.1 + 0.5, 0.55, str(valeur), ha="center", fontsize=9, color="white")
    ax.text(i * 1.1 + 0.5, 0.44, unite, ha="center", fontsize=7.5, color="#333")
    if i < len(temps) - 1:
        ax.annotate("", xy=(i * 1.1 + 1.14, 0.62), xytext=(i * 1.1 + 1.02, 0.62),
                    arrowprops=dict(arrowstyle="->", color="#666"))
ax.set_xlim(0, len(temps) * 1.1 + 0.05); ax.set_ylim(0.3, 1.0)
fig.tight_layout(); fig.savefig(os.path.join(OUT, "als_chaine.png"), dpi=150); plt.close(fig)

print("Figures OK :", os.path.join(OUT, "als_rmse_grid.png"), "|", os.path.join(OUT, "als_chaine.png"))
