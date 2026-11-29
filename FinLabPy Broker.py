import backtrader as bt  # Библиотека BackTrader
import logging
from FinLabPy.Config import brokers, default_broker  # Все брокеры и брокер по умолчанию
from FinLabPy.BackTrader import Store  # Хранилище BackTrader
from FinLabPy.Schedule.MOEX import Stocks  # Расписание торгов фондового рынка Московской Биржи
## Finam IIS tapi_sk_wWgNMD6ORFGixUtdmLwOOg
## Finam 3969 tapi_sk_WNSbOZhnQxKtuDYMXOwylg
## T-invest Demo t.91sYLaVvz23FEmyNX1IBYTtVDSRxGT3dVEGOGRUN-8PseDhVSUCUBvtnFc16mg6ZC_rz7n1KpN6s5v03DhGzYQ
## T-invest.     t.vlLyg4qEcLVfbPM3oJO-r-GK1idkucMubm6PmyIJKJqjh5lTCtLbFQ2ZdJHxssT0P1iOJ_WH4OB-oteE70E9ZQ

def get_cash_value():
    cash = cerebro.broker.getcash()  # Свободные средства
    value = cerebro.broker.getvalue()  # Стоимость портфеля
  #  equity = cerebro.broker.getequity()  # Стоимость портфеля
    print(f'Свободные средства : {cash}')
    print(f'Стоимость позиций  : {value - cash}')
    print(f'Стоимость портфеля : {value}')
  #  print(f'Свободные equity : {equity}')

def get_trades():
    # Получение списка всех открытых сделок
    my_open_trades = cerebro.broker.get_trades()

    for data, trades in my_open_trades.items():
      for trade in trades:
        #if trade.status == trade.Open:
            print(f"Актив: {data._name}, Направление: {trade.size}, Цена: {trade.price}")

class AutoStopOrStopTrail(bt.Strategy):
    params = dict(
        stop_loss=0.02,  # price is 2% less than the entry point
        trail=False,
        buy_limit=False,
        risk=4,         # max Потеря в % от Депозита
        all_in=None,    # ставим весь депозит на кон
     )

    buy_or_sell_order = None  # default value for a potential buy_or_sell_order

def notify_trade(self, trade):
    # Убедимся, что сделка полностью закрыта
    if not trade.isclosed:
        return
        
    print('--- СДЕЛКА ЗАКРЫТА ---')
    print(f'Инструмент: {trade.data._name}')
    print(f'Статус: {trade.status_names[trade.status]}')
    print(f'Итоговая прибыль: {trade.pnlcomm:.2f}') # Прибыль/убыток с учетом комиссии
    def notify_order(self, order):
        if order.status == order.Cancelled:
            print('CANCEL@price: {:.2f} {}'.format(
                order.executed.price, 'buy' if order.isbuy() else 'sell'))
            return

        if not (order.status == order.Completed or order.status == bt.Order.Partial):
            return  # discard any other notification

        if not self.position:  # we left the market
            print('Left@price: {:.2f}'.format(order.executed.price))
            return

        # We have entered the market
        print('Enter @price: {:.2f} {}'.format(order.executed.price, 'buy' if order.isbuy() else 'sell'))

    def next(self):
        if not self.position and self.crossup > 0:
            if self.buy_or_sell_order:  # something was pending
                self.cancel(self.buy_or_sell_order)

            # not in the market and signal triggered
            if not self.p.buy_limit:
                self.buy_or_sell_order = self.buy(transmit=False)
            else:
                price = self.data.close[0] * (1.0 - self.p.buy_limit)

                # transmit = False ... await child order before transmission
                self.buy_or_sell_order = self.buy(price=price, exectype=bt.Order.Limit,
                                          transmit=False)

            # Setting parent=buy_order ... sends both together
            if not self.p.trail:
                stop_price = self.data.close[0] * (1.0 - self.p.stop_loss)
                self.sell(exectype=bt.Order.Stop, price=stop_price,
                          parent=self.buy_or_sell_order)
            else:
                self.sell(exectype=bt.Order.StopTrail,
                          trailamount=self.p.trail,
                          parent=self.buy_or_sell_order)

class UniRiskSizer(bt.Sizer):

    def _getsizing(self, comminfo, cash, data, isbuy):

        if comminfo.p.margin:   # работаем с фьючерсами?
            max_size = cash / comminfo.p.margin  # Кэш / ГО
        else:
            max_size = cash / self.strategy.entry_price # Кэш / вход

        if self.strategy.p.all_in:
            size = int(max_size) - 1
            if size <= 0:
                return 0

            direction = 2 * isbuy - 1  # = 1 при входе в лонг, -1 - в шорт

            self.strategy.stop_loss_price = int(
                self.strategy.entry_price - 
                direction * cash * (self.strategy.p.risk / 100) / 
                (size * comminfo.p.mult))

            return size

        spread = abs(self.strategy.entry_price -
                     self.strategy.stop_loss_price)
        spread_cost = spread * comminfo.p.mult
        if spread_cost == 0:
            return 0  # Цена входа и стопа совпали, не можем войти
        risk_size = cash * (self.strategy.p.risk / 100) / spread_cost
        size = int(min(risk_size, max_size)) - 1

        return size
    


if __name__ == '__main__':  # Точка входа при запуске этого скрипта
    cerebro = bt.Cerebro()  # Инициируем "движок" BackTrader (Cerebro = Мозг на испанском)
    #store = Store(broker=default_broker)  # Хранилище брокера по умолчанию
    #store = Store(broker=brokers['АлорФ'])  # Хранилище выбранного брокера
    store = Store(broker=brokers['Финам'])  # Хранилище выбранного брокера
    broker = store.getbroker()  # Брокер
    cerebro.setbroker(broker)  # Устанавливаем брокера
    schedule = Stocks()  # Расписание биржи
    print(f'\nБрокер  : {broker.store.broker.name}')
    print(f'\nСтартовый капитал ')
    get_cash_value()  # Отображаем статистику портфеля до запуска ТС
 #   get_trades()
    cerebro.addsizer(UniRiskSizer)
    cerebro.addstrategy(AutoStopOrStopTrail, all_in=False)  # Добавляем торговую систему
    # Добавление анализатора перед запуском
    cerebro.addanalyzer(bt.analyzers.TradeAnalyzer, _name="trade_analyzer")
    cerebro.run()  # Запуск ТС. Пока ее у нас нет
   # analysis = results[0].analyzers.trade_analyzer.get_analysis()

    # Вывод результатов
    #print(analysis)
    print('\nКонечный капитал')
    get_cash_value()  # Отображаем статистику портфеля после запуска ТС