from services.portfolio_stress import historical_portfolio_stress

def test_portfolio_stress_requires_history():
    assert historical_portfolio_stress({"A":[".01"]*20,"B":[".02"]*20},{"A":".5","B":".5"})["status"]=="INSUFFICIENT_HISTORY"

def test_portfolio_stress_returns_correlation_and_tail_metrics():
    a=[str((i%7-3)/1000) for i in range(80)]
    b=[str((i%7-3)/1000) for i in range(80)]
    result=historical_portfolio_stress({"A":a,"B":b},{"A":".5","B":".5"})
    assert result["status"]=="HISTORICAL_STRESS_ONLY"
    assert result["correlation_matrix"]["A"]["B"]=="1"
